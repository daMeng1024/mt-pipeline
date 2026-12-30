"""升级版 8 阶段状态机调度器：
- 会话续聊（--resume / --conversation）支持闸门 A 多轮讨论、构建失败自动修复、审查阻断回炉；
- 确定性程序门禁（BUILD_TEST、diff 审查采集、权限拒绝/空产出/只读防误改硬拦截）；
- 三档自测模式（unit_only / auto_local / manual_local）；
- 结构化 events.jsonl 轨迹 + SSE 实时广播。
"""

from __future__ import annotations

from mt_pipeline import manual_takeover, openspec_flow

import contextlib
import hashlib
import json
import re
import subprocess
import threading
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

from mt_pipeline.acceptance import AcceptanceRequest, run_acceptance
from mt_pipeline.acceptance_confirmation import ConfirmAcceptanceRequest, run_confirmation
from mt_pipeline.config import AppConfig, StageEngineConfig
from mt_pipeline.db import Database, utc_now_iso
from mt_pipeline.delivery_jobs import delivery_job_summary
from mt_pipeline.dingtalk_bot import format_next_actions_menu
from mt_pipeline.engines import (
    EngineResult,
    detect_quota_or_rate_limit_error,
    is_missing_session_error,
    run_engine,
)
from mt_pipeline.gates import (
    BuildTestGateResult,
    check_scope_drift,
    collect_branch_changed_files,
    collect_review_diff_bundle,
    detect_cross_task_file_conflicts,
    evaluate_proof_of_work,
    extract_mentioned_files,
    foreign_queue_holder,
    parse_review_verdict,
    query_build_queue_status,
    run_build_and_test_gate,
    snapshot_dirty_fingerprint,
    stop_task_local_services,
)
from mt_pipeline.models import SelftestMode, TaskStatus
from mt_pipeline.mr_deliver import (
    DeliverError,
    check_worktree_whitespace,
    execute_mr_deliver,
    execute_multi_repo_mr_deliver,
    run_mr_dry_run,
)
from mt_pipeline.local_tests import clean_local_tests
from mt_pipeline.multi_repo import (
    collect_task_changed_files,
    format_task_repos_display,
    get_task_bound_repos,
    get_task_target_projects,
    infer_projects_from_text,
    known_project_names,
    normalize_project_list,
    parse_target_projects_from_plan,
    resolve_readonly_reference_repos,
)
from mt_pipeline.mr_watch import (
    apply_triage_to_comments,
    discover_task_mrs,
    extract_mr_product_questions,
    mark_watch_fixing_delivered,
    parse_mr_triage_markdown,
    strip_triage_json_block,
)
from mt_pipeline.notifier import ShaniuNotifier
from mt_pipeline.product_qa import (
    build_mr_product_draft,
    build_product_draft,
    extract_questions_from_plan,
    resolve_product_and_tester,
)
from mt_pipeline.prompts import (
    IMPLEMENT_RESULT_RULE,
    build_analyze_prompt,
    build_clarify_prompt,
    build_draft_mr_prompt,
    build_fix_build_failure_resume_prompt,
    build_fix_fresh_prompt,
    build_fix_review_resume_prompt,
    build_implement_prompt,
    build_mr_triage_prompt,
    build_plan_chat_resume_prompt,
    build_review_prompt,
    build_selftest_prompt,
    build_selftest_resume_prompt,
    build_retest_context,
    rework_context,
    split_chat_reply_and_plan,
)
from mt_pipeline.repo_pool import (
    RepoPoolError,
    RepoPoolManager,
    build_branch_name,
    list_changed_relative_paths,
)
from mt_pipeline.selftest_data_prep import (
    STAGE_PREP_TEST_DATA,
    SelftestDataPrepManager,
)
from mt_pipeline.selftest_progress import (
    STATUS_LABELS,
    SelftestProgressWatcher,
    init_progress,
    load_progress,
    prepare_resume_progress,
    summarize as summarize_selftest_progress,
)
from mt_pipeline.selftest_timeout import SelftestTimeoutPolicy
from mt_pipeline import print_windows
from mt_pipeline.trace import TaskEventBus, TraceWriter, prompt_file_path
from mt_pipeline.workspace import TaskWorkspace
from mt_pipeline import case_revision, plan_review, requirement_sync, rework, seafile_docs
from mt_pipeline.code_baseline import ReferenceRepos
from mt_pipeline.prompt_limits import usage_hint
from mt_pipeline.stage_results import (
    assess_selftest, business_items, current_selftest, ignore_review_blocker, implementation_result,
    note_denials, pending_schema_files, pending_selftest, selftest_blocker, selftest_proof, unresolved_selftest,
)
from mt_pipeline.zentao import (
    ZentaoError,
    fetch_zentao_item,
    hydrate_zentao_markdown_images,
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


# 审查一次看全改动，避免每轮只看到截断后的前半部分。
REVIEW_DIFF_MAX_CHARS = 60_000
# Linux 单个命令行参数上限为 128 KiB，给引擎追加内容留出余量。
PROMPT_ARG_MAX_BYTES = 120_000


class PipelineRunner:
    """单机状态机引擎：同一任务串行推进，不同任务可独立并发执行，全事件通过 TaskEventBus 推 SSE。"""

    def __init__(
        self,
        config: AppConfig,
        db: Database,
        repo_pool: RepoPoolManager,
        notifier: ShaniuNotifier,
        event_bus: Optional[TaskEventBus] = None,
        model_catalog: Optional[Any] = None,
    ) -> None:
        self.config = config
        self.db = db
        self.repo_pool = repo_pool
        self.notifier = notifier
        self.bus = event_bus or TaskEventBus()
        self.model_catalog = model_catalog
        self.mr_poller: Optional[Any] = None
        self._active_lock = threading.Lock()
        self._active_tasks: Dict[int, threading.Thread] = {}
        # 本机只能跑一套业务服务。只查全局锁不够，两个任务可能同时看到空闲，所以自测之间再排一次队。
        self._selftest_slot = threading.Lock()
        self._selftest_slot_owner = ""
        self.reference_repos = ReferenceRepos()
        self.acceptance_previews: Dict[tuple[int, int], Path] = {}
        self._cancel_events: Dict[int, threading.Event] = {}
        self._data_prep = SelftestDataPrepManager(
            config=self.config,
            db=self.db,
            load_workspace=self._load_workspace,
            resolve_stage_engine=self.resolve_stage_engine,
            resolve_reusable_session_id=lambda tid, st, eng, sid: self._resolve_reusable_session_id(
                tid, stage=st, target_engine=eng, raw_sid=sid
            ),
            clear_stage_session=self._clear_stage_session,
            execute_ai_step=self._execute_ai_step,
            clock=lambda: self._clock(),
        )

    def is_running(self, task_id: int) -> bool:
        with self._active_lock:
            t = self._active_tasks.get(task_id)
            return bool(t and t.is_alive())

    def stop_task(self, task_id: int) -> bool:
        self._data_prep.cancel(task_id)
        with self._active_lock:
            ev = self._cancel_events.get(task_id)
            if ev is not None:
                ev.set()
                return True
        return False

    def _get_cancel_event(self, task_id: int) -> Optional[threading.Event]:
        with self._active_lock:
            return self._cancel_events.get(task_id)

    def _clock(self) -> float:
        return time.monotonic()

    def _wait_or_cancelled(self, task_id: int, timeout_sec: float) -> bool:
        """可中断等待：返回 True 表示收到人工中止信号。"""
        ev = self._get_cancel_event(task_id)
        if ev is not None:
            return bool(ev.wait(max(0.0, timeout_sec)))
        time.sleep(max(0.0, timeout_sec))
        return False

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

    def take_over(self, task_id: int) -> list[str]:
        with self._active_lock:
            active = self._active_tasks.get(task_id)
            if (active and active.is_alive()) or self._data_prep.has_active_threads(task_id):
                raise ValueError("任务仍在运行，请先中止并等待收尾")
            with self.db.connect() as conn:
                slots = manual_takeover.take_over(conn, task_id)
        self._publish_state(task_id)
        return slots

    def _spawn(self, task_id: int, fn, *args, before_start=None, **kwargs) -> None:
        with self._active_lock:
            existing = self._active_tasks.get(task_id)
            if existing and existing.is_alive():
                raise RuntimeError(f"任务 #{task_id} 正在执行中，请稍候")

            task = self.db.get_task(task_id)
            if task and task["status"] == TaskStatus.MANUAL_TAKEOVER:
                raise RuntimeError("任务已由人工接管，不能启动流水线")
            if before_start:
                before_start()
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
        self._data_prep.wait_idle(task_id, timeout=min(timeout, 5.0))

    def resolve_stage_engine(
        self, task: Dict[str, Any], stage: str
    ) -> StageEngineConfig:
        base = self.config.engines.get(stage)
        if base is None and stage == "clarify":
            an = self.config.engines.get("analyze")
            if an is not None:
                base = an.model_copy(
                    update={
                        "readonly": True,
                        "timeout_sec": min(int(an.timeout_sec or 600), 600),
                        "max_tool_calls": (
                            min(int(an.max_tool_calls), 25)
                            if an.max_tool_calls
                            else 0
                        ),
                    }
                )
        if base is None and stage == STAGE_PREP_TEST_DATA:
            src = self.config.engines.get("selftest") or self.config.engines.get(
                "implement"
            )
            if src is not None:
                base = src.model_copy(
                    update={
                        "readonly": False,
                        "timeout_sec": min(int(src.timeout_sec or 600), 600),
                        "max_tool_calls": (
                            min(int(src.max_tool_calls), 45)
                            if src.max_tool_calls
                            else 45
                        ),
                    }
                )
        if base is None:
            base = StageEngineConfig()
        overrides = (task.get("engine_overrides") or {}).get(stage)
        if not overrides or not isinstance(overrides, dict):
            return base.model_copy(deep=True)
        merged = base.model_dump()
        ov_engine = overrides.get("engine")
        if ov_engine and str(ov_engine).strip().lower() != (base.engine or "").strip().lower():
            # 跨引擎覆盖且未显式指定新模型/强度时，不继承原默认引擎的 model/effort
            if "model" not in overrides or overrides.get("model") is None:
                merged["model"] = ""
            if "effort" not in overrides or overrides.get("effort") is None:
                merged["effort"] = ""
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
            item_type=task["item_type"],
            zentao_id=task["zentao_id"],
            title=task.get("title") or f"禅道 {task['zentao_id']}",
            project=task["project"],
            branch=task.get("branch_name") or "",
            existing_dir=task.get("workspace_dir"),
            instance_id=task["id"] if openspec_flow.enabled(task) else None,
        )

    def _collect_task_review_bundle(
        self, task: Dict[str, Any], *, max_chars: int = 26000
    ) -> Tuple[str, str, List[str]]:
        """采集单仓或多绑定仓的变更摘要、diff 文本与分支变更文件列表。"""
        bound = get_task_bound_repos(task)
        if len(bound) <= 1:
            rp = Path(bound[0]["repo_path"]) if bound else Path(task["repo_path"])
            st_sum, diff_txt = collect_review_diff_bundle(
                rp, self.config.git.ignored_untracked, max_chars=max_chars
            )
            br_changed = collect_branch_changed_files(
                rp, self.config.git.ignored_untracked
            )
            return st_sum, diff_txt, br_changed

        # 先满足改动小的仓库，剩余额度留给改动大的仓库，避免平分后两边都被截断。
        existing = [b for b in bound if Path(b["repo_path"]).exists()]
        collected = {
            b["repo_slot"]: collect_review_diff_bundle(
                Path(b["repo_path"]), self.config.git.ignored_untracked, max_chars=max_chars
            )
            for b in existing
        }
        left = max_chars
        for idx, b in enumerate(sorted(existing, key=lambda b: len(collected[b["repo_slot"]][1]))):
            share = max(4000, left // (len(existing) - idx))
            if len(collected[b["repo_slot"]][1]) > share:
                collected[b["repo_slot"]] = collect_review_diff_bundle(
                    Path(b["repo_path"]), self.config.git.ignored_untracked, max_chars=share
                )
            left -= len(collected[b["repo_slot"]][1])
        st_parts: List[str] = []
        diff_parts: List[str] = []
        all_changed: List[str] = []
        for b in existing:
            rp = Path(b["repo_path"])
            head = f"[{b['project']} / {b['repo_slot']}]"
            st_one, diff_one = collected[b["repo_slot"]]
            st_parts.append(f"{head}\n{st_one}")
            diff_parts.append(f"### 仓库 {head}（`{rp}`）\n{diff_one}")
            for rel in collect_branch_changed_files(rp, self.config.git.ignored_untracked):
                all_changed.append(f"{b['repo_slot']}::{rel}")
        return "\n\n".join(st_parts), "\n\n".join(diff_parts), all_changed

    def _ensure_bound_repos_for_implement(
        self, task_id: int, *, skip_branch_prepare: bool = False
    ) -> Tuple[Dict[str, Any], List[Dict[str, str]]]:
        """进入 4.IMPLEMENT 编码阶段时，按确认的 target_projects 原子锁定 1~N 个仓库槽位并准备同名分支。"""
        task = self.db.get_task(task_id)
        assert task is not None
        known_projs = known_project_names(self.config)
        target_projects = get_task_target_projects(task, known_projs)
        if not target_projects:
            target_projects = [str(task.get("project") or "trade_cloud")]

        extra = dict(task.get("extra_context") or {})
        pref_slots: Dict[str, str] = dict(extra.get("preferred_slots") or {})
        if task.get("repo_slot") and task.get("project") and task["project"] not in pref_slots:
            pref_slots[str(task["project"])] = str(task["repo_slot"])

        all_pool_slots = self.db.list_repo_slots()
        if not all_pool_slots and task.get("repo_slot") and task.get("repo_path"):
            # 兼容未初始化 repo_slots 表的独立单测夹具
            fallback_bound = [
                {
                    "project": str(task["project"]),
                    "repo_slot": str(task["repo_slot"]),
                    "repo_path": str(task["repo_path"]),
                    "branch_name": str(task.get("branch_name") or ""),
                }
            ]
            return task, fallback_bound

        locked_now = {r["name"]: r for r in self.db.list_task_locked_slots(task_id)}
        existing_bound = get_task_bound_repos(task)
        already_matched = (
            bool(existing_bound)
            and [b["project"] for b in existing_bound] == target_projects
            and all(b["repo_slot"] in locked_now for b in existing_bound)
        )

        if already_matched:
            acquired_slots = [locked_now[b["repo_slot"]] for b in existing_bound]
        else:
            acquired_slots = self.repo_pool.acquire_slots_atomic(
                task_id=task_id,
                projects=target_projects,
                preferred_slots=pref_slots,
            )

        target_branch = task.get("branch_name") or build_branch_name(
            author=self.config.git.branch_author,
            item_type=task["item_type"],
            zentao_id=task["zentao_id"],
            title=task.get("title") or f"task-{task['zentao_id']}",
        )
        use_existing = bool(extra.get("existing_branch"))
        fetch_remote = not bool(extra.get("skip_git_fetch"))

        need_prepare = (not skip_branch_prepare) or (not already_matched)
        bound_repos: List[Dict[str, str]] = []
        for s in acquired_slots:
            if need_prepare:
                base_br = str(s.get("base_branch") or "master").strip() or "master"
                branch_info = self.repo_pool.prepare_branch(
                    repo_path=s["path"],
                    base_branch=base_br,
                    target_branch=target_branch,
                    use_existing_branch=use_existing,
                    fetch_remote=fetch_remote,
                )
                self.db.add_event(
                    task_id,
                    "BRANCH_READY",
                    f"[{s['project']}/{s['name']}] 分支就绪：{branch_info['branch']} ({branch_info['action']})",
                )
            bound_repos.append(
                {
                    "project": str(s["project"]),
                    "repo_slot": str(s["name"]),
                    "repo_path": str(s["path"]),
                    "branch_name": target_branch,
                }
            )

        extra["target_projects"] = target_projects
        extra["bound_repos"] = bound_repos
        primary = bound_repos[0]
        updated_task = self.db.update_task(
            task_id,
            project=primary["project"],
            repo_slot=primary["repo_slot"],
            repo_path=primary["repo_path"],
            branch_name=target_branch,
            extra_context=extra,
        )
        if not already_matched:
            bound_desc = ", ".join(f"{b['project']}({b['repo_slot']})" for b in bound_repos)
            self.db.add_event(
                task_id,
                "REPOS_BOUND",
                f"已锁定编码仓库槽位：{bound_desc}（分支：{target_branch}）",
                {"bound_repos": bound_repos},
            )
        return updated_task, bound_repos

    def _ensure_existing_branch_bound_repos(
        self, task_id: int
    ) -> Tuple[Dict[str, Any], List[Dict[str, str]]]:
        """提意见改代码时复用已锁槽位；若原槽位已释放（如 DELIVERED 完结回收），自动锁空闲干净槽位并检出原特性分支。"""
        task = self.db.get_task(task_id)
        assert task is not None
        known_projs = known_project_names(self.config)
        target_projects = get_task_target_projects(task, known_projs)
        if not target_projects:
            target_projects = [str(task.get("project") or "trade_cloud")]

        all_pool_slots = self.db.list_repo_slots()
        if not all_pool_slots and task.get("repo_slot") and task.get("repo_path"):
            fallback_bound = [
                {
                    "project": str(task["project"]),
                    "repo_slot": str(task["repo_slot"]),
                    "repo_path": str(task["repo_path"]),
                    "branch_name": str(task.get("branch_name") or ""),
                }
            ]
            return task, fallback_bound

        locked_before = {r["name"]: r for r in self.db.list_task_locked_slots(task_id)}
        existing_bound = get_task_bound_repos(task)
        already_matched = (
            bool(existing_bound)
            and [b["project"] for b in existing_bound] == target_projects
            and all(
                b["repo_slot"] in locked_before and Path(b["repo_path"]).exists()
                for b in existing_bound
            )
        )
        if already_matched:
            return task, existing_bound

        target_branch = str(task.get("branch_name") or "").strip()
        if not target_branch:
            raise RepoPoolError(
                "当前任务未记录原特性分支名，无法自动检出空闲槽位续接改代码"
            )

        extra = dict(task.get("extra_context") or {})
        fetch_remote = not bool(extra.get("skip_git_fetch"))

        # 自动从各目标项目挑选空闲干净槽位（已由本任务锁定的同项目槽位直接复用，不抢他人锁）
        acquired_slots = self.repo_pool.acquire_slots_atomic(
            task_id=task_id,
            projects=target_projects,
            preferred_slots=None,
        )
        newly_locked_slots = [s for s in acquired_slots if s["name"] not in locked_before]
        checked_out_slots: List[Dict[str, Any]] = []
        try:
            for s in newly_locked_slots:
                br_info = self.repo_pool.checkout_existing_branch(
                    repo_path=s["path"],
                    target_branch=target_branch,
                    fetch_remote=fetch_remote,
                )
                checked_out_slots.append(s)
                self.db.add_event(
                    task_id,
                    "BRANCH_REBOUND",
                    f"[{s['project']}/{s['name']}] 已重新锁定槽位并检出原分支：{br_info['branch']} ({br_info['action']})",
                )
        except Exception:
            for s in newly_locked_slots:
                if s in checked_out_slots:
                    try:
                        base_br = str(s.get("base_branch") or "master").strip() or "master"
                        self.repo_pool.prepare_branch(
                            repo_path=s["path"],
                            base_branch=base_br,
                            target_branch=base_br,
                            use_existing_branch=True,
                            fetch_remote=False,
                        )
                    except Exception:
                        pass
                self.db.release_repo_slot(s["name"], task_id=task_id)
            raise

        bound_repos: List[Dict[str, str]] = [
            {
                "project": str(s["project"]),
                "repo_slot": str(s["name"]),
                "repo_path": str(s["path"]),
                "branch_name": target_branch,
            }
            for s in acquired_slots
        ]
        if extra.get("released_repo_slot"):
            extra["last_released_repo_slot"] = extra.pop("released_repo_slot")
        extra["target_projects"] = target_projects
        extra["bound_repos"] = bound_repos
        primary = bound_repos[0]
        updated_task = self.db.update_task(
            task_id,
            project=primary["project"],
            repo_slot=primary["repo_slot"],
            repo_path=primary["repo_path"],
            branch_name=target_branch,
            extra_context=extra,
        )
        bound_desc = ", ".join(f"{b['project']}({b['repo_slot']})" for b in bound_repos)
        self.db.add_event(
            task_id,
            "REPOS_REBOUND",
            f"提意见改代码已续接绑定仓库槽位：{bound_desc}（分支：{target_branch}）",
            {"bound_repos": bound_repos},
        )
        return updated_task, bound_repos

    def _run_multi_or_single_build_gate(
        self, task: Dict[str, Any], log_file: Path, tw: TraceWriter
    ) -> BuildTestGateResult:
        """对单个或多个已绑定仓库依次执行确定性 BUILD_TEST 硬门禁并汇总结果。"""
        bound = get_task_bound_repos(task)
        if len(bound) <= 1:
            rp = Path(bound[0]["repo_path"]) if bound else Path(task["repo_path"])
            return run_build_and_test_gate(
                self.config,
                task=task,
                repo_path=rp,
                log_file=log_file,
                trace_writer=tw,
            )

        results: List[Tuple[Dict[str, str], BuildTestGateResult]] = []
        for idx, b in enumerate(bound):
            rp = Path(b["repo_path"])
            sub_task = {
                **task,
                "project": b["project"],
                "repo_slot": b["repo_slot"],
                "repo_path": b["repo_path"],
                # 自定义单测命令仅作用于主仓，协同仓按各自项目契约自动推断
                "test_command": (task.get("test_command") or "") if idx == 0 else "",
            }
            sub_log = log_file.with_name(f"{log_file.stem}-{b['repo_slot']}.log")
            tw.emit("system", f"开始构建/单测门禁 [{idx + 1}/{len(bound)}]：{b['project']} ({b['repo_slot']})")
            res = run_build_and_test_gate(
                self.config,
                task=sub_task,
                repo_path=rp,
                log_file=sub_log,
                trace_writer=tw,
            )
            results.append((b, res))
            if res.resource_blocked:
                return res

        # 合并日志文件与聚合报告
        log_chunks: List[str] = []
        md_sections: List[str] = []
        cmd_list: List[str] = []
        tail_failed: List[str] = []
        all_passed = all(r.passed for _, r in results)
        all_skipped = all(r.skipped for _, r in results)
        total_run = sum(r.tests_run for _, r in results)
        total_fail = sum(r.tests_failed for _, r in results)
        total_err = sum(r.tests_errors for _, r in results)
        total_dur = sum(r.duration_ms for _, r in results)
        first_fail_rc = next((r.exit_code for _, r in results if not r.passed and r.exit_code != 0), 0 if all_passed else 1)

        for b, r in results:
            tag = f"{b['project']} ({b['repo_slot']})"
            cmd_list.append(f"[{b['project']}] {r.command_display}")
            sub_log_p = log_file.with_name(f"{log_file.stem}-{b['repo_slot']}.log")
            if sub_log_p.exists():
                log_chunks.append(f"=== {tag} ===\n" + sub_log_p.read_text(encoding="utf-8", errors="replace"))
            md_sections.append(f"## 仓库：{tag}\n\n" + r.report_markdown.lstrip("#").lstrip())
            if not r.passed:
                tail_failed.append(f"=== 失败仓库：{tag} ===\n命令：{r.command_display}\n{r.output_tail[-2000:]}")

        log_file.parent.mkdir(parents=True, exist_ok=True)
        log_file.write_text("\n\n".join(log_chunks), encoding="utf-8")

        per_sum = "；".join(
            f"{b['project']}: {'PASS' if r.passed else 'FAILED'}({r.summary})"
            for b, r in results
        )
        overall_label = "PASS 通过" if all_passed else "FAILED 未通过"
        merged_md = (
            f"# 编译与单测硬门禁报告（BUILD_TEST · 共 {len(results)} 个仓库）\n\n"
            f"- 结论：**{overall_label}**\n"
            f"- 汇总：{per_sum}\n"
            f"- 总用例：`Tests run={total_run}, Failures={total_fail}, Errors={total_err}` | 总耗时：`{total_dur / 1000:.1f}s`\n\n"
            + "\n\n".join(md_sections)
        )
        return BuildTestGateResult(
            passed=all_passed,
            skipped=all_skipped,
            command_display=" && ".join(cmd_list),
            exit_code=0 if all_passed else first_fail_rc,
            tests_run=total_run,
            tests_failed=total_fail,
            tests_errors=total_err,
            duration_ms=total_dur,
            summary=per_sum[:380],
            output_tail="\n\n".join(tail_failed) if tail_failed else (results[-1][1].output_tail if results else ""),
            report_markdown=merged_md,
        )

    # ==================== 公开触发入口 ====================

    def start_to_plan_gate(self, task_id: int, *, sync: bool = False) -> None:
        if sync:
            self._run_to_plan_gate(task_id)
        else:
            self._spawn(task_id, self._run_to_plan_gate)

    def clarify_requirement(
        self,
        task_id: int,
        *,
        feedback: str = "",
        also_reanalyze: bool = False,
        fresh_session: bool = False,
        sync: bool = False,
    ) -> None:
        if sync:
            self._run_clarify_action(
                task_id,
                feedback=feedback,
                also_reanalyze=also_reanalyze,
                fresh_session=fresh_session,
            )
        else:
            self._spawn(
                task_id,
                self._run_clarify_action,
                feedback=feedback,
                also_reanalyze=also_reanalyze,
                fresh_session=fresh_session,
            )

    def chat_plan(
        self,
        task_id: int,
        *,
        message: str,
        fresh_session: bool = False,
        question: bool = False,
        sync: bool = False,
    ) -> None:
        if sync:
            self._run_plan_chat(task_id, message=message, fresh_session=fresh_session, question=question)
        else:
            self._spawn(
                task_id,
                self._run_plan_chat,
                question=question,
                message=message,
                fresh_session=fresh_session,
            )

    def review_plan(self, task_id: int, *, sync: bool = False) -> None:
        """闸门 A 手动复核当前方案。"""
        if sync:
            self._run_plan_review(task_id)
        else:
            self._spawn(task_id, self._run_plan_review)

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

    def sync_requirement(self, task_id: int, *, draft: Optional[str], expected: str) -> None:
        self._spawn(task_id, requirement_sync.sync_requirement, runner=self,
                    automatic=False, draft=draft, expected=expected)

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

    def submit_code_feedback(
        self,
        task_id: int,
        *,
        feedback: str,
        fresh_session: bool = True,
        retest_ids: Optional[List[str]] = None,
        sync: bool = False,
    ) -> None:
        """基于人工代码意见发起定点返工（已释放槽位自动续接原分支，修完停在闸门 B，绝不自动 push）。"""
        if sync:
            self._run_code_feedback(
                task_id, feedback=feedback, fresh_session=fresh_session, retest_ids=retest_ids
            )
        else:
            self._spawn(
                task_id,
                self._run_code_feedback,
                feedback=feedback,
                fresh_session=fresh_session,
                retest_ids=retest_ids,
            )

    def start_acceptance_confirmation(self, task_id: int, coordinator, req: ConfirmAcceptanceRequest) -> None:
        self._spawn(task_id, run_confirmation, runner=self, coordinator=coordinator, request=req)

    def start_acceptance(self, task_id: int, req: AcceptanceRequest) -> None:
        self._spawn(task_id, run_acceptance, runner=self, req=req)

    def triage_mr_comments(
        self,
        task_id: int,
        *,
        comments_text: str,
        note_ids: List[int],
        extra_note: str = "",
        sync: bool = False,
        automatic: bool = False,
    ) -> None:
        """只读核实 GitLab MR 评审意见（不改业务代码、不消耗待处理队列、不改任务状态）。"""
        def reserve():
            # 先取得任务启动权再登记尝试。无结果、超限或重启后均不自动重复扣费。
            def mark(extra):
                watch = extra.setdefault("mr_watch", {})
                chosen = [c for c in watch.get("pending_comments", []) if int(c["note_id"]) in note_ids]
                if automatic and (len(chosen) != len(note_ids) or any(
                        c.get("triage") or c.get("triage_attempted") for c in chosen)):
                    raise RuntimeError("评论状态已变化，等待下一轮核实")
                for comment in chosen:
                    comment["triage_attempted"] = True
                watch["triage_report_ids"] = []
            self.db.mutate_extra_context(task_id, mark)

        if sync:
            reserve()
            self._run_mr_triage(
                task_id,
                automatic=automatic,
                comments_text=comments_text,
                note_ids=note_ids,
                extra_note=extra_note,
            )
        else:
            self._spawn(
                task_id,
                self._run_mr_triage,
                before_start=reserve,
                automatic=automatic,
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
        retest_ids: Optional[List[str]] = None,
        mr_retest: Optional[dict] = None,
        sync: bool = False,
    ) -> None:
        """按 GitLab MR 评审意见启动定点修复（默认 Fresh Context，修完停在闸门 B，绝不自动 push）。"""
        if sync:
            self._run_mr_comments_fix(
                task_id,
                mr_retest=mr_retest,
                comments_text=comments_text,
                note_ids=note_ids,
                extra_note=extra_note,
                fresh_session=fresh_session,
                retest_ids=retest_ids,
            )
        else:
            self._spawn(
                task_id,
                self._run_mr_comments_fix,
                mr_retest=mr_retest,
                comments_text=comments_text,
                note_ids=note_ids,
                extra_note=extra_note,
                fresh_session=fresh_session,
                retest_ids=retest_ids,
            )

    def confirm_rework_cases(self, task_id: int, changes: list[case_revision.CaseChange], source: str) -> None:
        """同一条修订可能从两个页面重复提交，写文件前在任务启动锁内重新读取审批版本。"""
        with self._active_lock:
            active = self._active_tasks.get(task_id)
            current = self.db.get_task(task_id)
            if not current or (active and active.is_alive()) or current["extra_context"].get("pending_case_changes"):
                raise ValueError("任务状态已变化，请刷新后重试")
            case_revision.apply_changes(self, current, changes, source)

    def decide_cases(self, task_id: int, decision: case_revision.CaseDecision) -> None:
        """编码发现冲突时接回构建，已有自测证据时从断点补测，不重新改代码。"""
        task = self.db.get_task(task_id)
        pending = (task["extra_context"] or {}).get("pending_case_changes")

        def confirm():
            current = self.db.get_task(task_id)
            extra = current["extra_context"] or {}
            if current["status"] not in ("WAIT_REVIEW_DECISION", "FAILED") or pending != extra.get("pending_case_changes"):
                raise ValueError("任务状态已变化，请刷新后重试")
            if pending:
                if decision.keep_original:
                    if decision.changes:
                        raise ValueError("保留原口径时不能同时修订")
                    self.db.mutate_extra_context(task_id, lambda ctx: ctx.pop("pending_case_changes"))
                    self.db.add_event(task_id, "CASE_KEPT", "人工决定保留原验收口径，继续构建验证")
                    return
                if {c.id for c in decision.changes} != {c["id"] for c in pending}:
                    raise ValueError("请确认所有待决策的验收项，或保留原口径")
            elif (current["current_stage"] not in ("review", "selftest")
                  or current_selftest(current, self._load_workspace(current)).get("status") not in ("fail", "blocked")
                  or current["selftest_mode"] != "auto_local" or decision.keep_original):
                raise ValueError("仅允许对已阻断的本地自动自测修订并补测")
            if current["selftest_mode"] == "unit_only" and not decision.selftest_mode:
                raise ValueError("修订验收后必须执行业务自测，请先切换自测模式")
            case_revision.apply_changes(self, current, decision.changes,
                                        "编码冲突" if pending else "自测补测", resume=not pending)
            if current["selftest_mode"] == "unit_only":
                self.db.update_task(task_id, selftest_mode=decision.selftest_mode)

        self._spawn(task_id, self._run_from_stage, stage="build_test" if pending else "selftest",
                    resume_session=True, before_start=confirm)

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
        auto_reply_mr_comments: bool = True,
        dry_run_only: bool = False,
        sync: bool = False,
    ) -> None:
        if sync:
            self._run_deliver(
                task_id,
                files=files,
                write_zentao_note=write_zentao_note,
                auto_reply_mr_comments=auto_reply_mr_comments,
                dry_run_only=dry_run_only,
            )
        else:
            self._spawn(
                task_id,
                self._run_deliver,
                files=files,
                write_zentao_note=write_zentao_note,
                auto_reply_mr_comments=auto_reply_mr_comments,
                dry_run_only=dry_run_only,
            )

    # ==================== 内部编排链路 ====================

    def _fail_task(self, task_id: int, stage: str, err: str) -> None:
        self._data_prep.cancel(task_id)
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
            self._stage_clarify(task_id, feedback="", resume=False)
            self._stage_analyze(task_id, feedback="", resume=False)
        except Exception as exc:
            task = self.db.get_task(task_id)
            stage = task["current_stage"] if task else "intake"
            self._fail_task(task_id, stage, str(exc))

    def _run_clarify_action(
        self,
        task_id: int,
        *,
        feedback: str = "",
        also_reanalyze: bool = False,
        fresh_session: bool = False,
    ) -> None:
        prev_task = self.db.get_task(task_id)
        if not prev_task:
            return
        prev_status = prev_task.get("status") or TaskStatus.QUEUED.value
        prev_stage = prev_task.get("current_stage") or "intake"
        prev_err = prev_task.get("error_message") or ""
        try:
            if not prev_task.get("workspace_dir"):
                self._stage_intake(task_id)
            self._stage_clarify(
                task_id, feedback=feedback, resume=(not fresh_session)
            )
            if also_reanalyze or prev_status in (
                TaskStatus.QUEUED.value,
                TaskStatus.INTAKE.value,
                TaskStatus.CLARIFYING.value,
            ) or (prev_status == TaskStatus.FAILED.value and prev_stage in ("intake", "clarify")):
                self._stage_analyze(
                    task_id, feedback=feedback, resume=(not fresh_session)
                )
            else:
                # 存量/后续阶段任务仅补跑或刷新需求解读时，不冲掉当前阶段与审批状态
                self.db.update_task(
                    task_id,
                    status=prev_status,
                    current_stage=prev_stage,
                    error_message=prev_err,
                )
                self._publish_state(task_id)
        except Exception as exc:
            if not also_reanalyze and prev_status not in (
                TaskStatus.QUEUED.value,
                TaskStatus.INTAKE.value,
                TaskStatus.CLARIFYING.value,
                TaskStatus.FAILED.value,
            ):
                # 补跑失败不破坏已进入方案/编码/MR草稿/已交付的原状态，仅记事件提示
                self.db.update_task(
                    task_id,
                    status=prev_status,
                    current_stage=prev_stage,
                    error_message=prev_err,
                )
                self.db.add_event(
                    task_id,
                    "CLARIFY_REFRESH_FAILED",
                    f"刷新需求解读失败（已保留原阶段状态 {prev_status}）：{str(exc)[:300]}",
                )
                self._publish_state(task_id)
                return
            cur = self.db.get_task(task_id)
            stage = cur["current_stage"] if cur else "clarify"
            self._fail_task(task_id, stage, str(exc))

    def _run_plan_chat(
        self, task_id: int, *, message: str, fresh_session: bool = False, question: bool = False
    ) -> None:
        task = self.db.get_task(task_id)
        try:
            if question and openspec_flow.enabled(task):
                openspec_flow.analyze(self, task, message, not fresh_session, question=True)
                return
            self._stage_analyze(
                task_id, feedback=message, resume=not fresh_session
            )
        except Exception as exc:
            if openspec_flow.enabled(task) and openspec_flow.current(task):
                self.db.update_task(task_id, status="WAIT_PLAN_APPROVAL", current_stage="analyze", error_message=str(exc))
                self.db.add_event(task_id, "SPEC_ACTION_FAILED", f"当前规格未替换：{str(exc)[:300]}")
                self._publish_state(task_id)
                return
            self._fail_task(task_id, "analyze", str(exc))

    def _run_plan_review(self, task_id: int) -> None:
        task = self.db.get_task(task_id)
        assert task is not None
        self.db.update_task(
            task_id, status=TaskStatus.ANALYZING.value, current_stage="analyze", error_message=""
        )
        self._publish_state(task_id)
        try:
            ws = self._load_workspace(task)
            eng_cfg = self.resolve_stage_engine(task, "analyze")
            eng_cfg.readonly = True
            prev_plan = ws.read_text(ws.plan_path)
            session_id = self._resolve_reusable_session_id(
                task_id, stage="analyze", target_engine=eng_cfg.engine,
                raw_sid=(task.get("session_map") or {}).get("analyze"),
            ) or ""
            review = plan_review.run_plan_review(
                self, task, ws, Path(task["repo_path"]),
                author_cfg=eng_cfg, session_id=session_id, trigger="manual",
            )
            self._finish_plan_stage(
                task_id, ws, eng_cfg=eng_cfg, prev_plan=prev_plan, source="方案复核",
                chat_reply="已复核当前方案。", session_id=session_id,
                is_revision=True, review=review,
            )
        except Exception as exc:
            # 方案本身没坏，回到闸门 A，不标失败。
            self.db.update_task(task_id, status=TaskStatus.WAIT_PLAN_APPROVAL.value, current_stage="analyze")
            self.db.add_event(task_id, "PLAN_REVIEW_FAILED", f"方案复核没有完成：{str(exc)[:300]}")
            self._publish_state(task_id)

    def _continue_from_build_test(
        self, task_id: int, *, from_standalone_build: bool = False
    ) -> None:
        """从 BUILD_TEST 推进到 REVIEW → SELFTEST → DRAFT_MR（遇人工暂停点自动停下）。"""
        def load():
            task = self.db.get_task(task_id)
            return task, self._load_workspace(task), (task.get("extra_context") or {}).get("retest") or {}

        task, ws, policy = load()
        if task["extra_context"].get("pending_case_changes"):
            return
        gate = current_selftest(task, ws)
        # 只改测试时编译没跑成（如等锁超时），重跑编译仍算同一轮。其他显式重跑一律完整回归。
        same_round = not from_standalone_build or (
            policy.get("scope") == "tests" and policy["fingerprint"] != gate.get("fingerprint"))
        built = reuse = False
        if (same_round and policy.get("scope") in rework.REUSE
                and gate.get("status") == "pass" and not pending_schema_files(ws)):
            if policy["scope"] == "tests":
                self._stage_build_test_with_autofix(task_id)
                built = True
                # 单测没过时会自动改代码并重新判断范围
                task, ws, policy = load()
            now = rework.snapshot(task, self.config.git.ignored_untracked, ws.read_text(ws.plan_path))
            reuse = bool(policy.get("scope") in rework.REUSE and now and now.fingerprint == policy["fingerprint"])
        if reuse:
            def mark_reuse(ctx):
                ctx["selftest_gate"].update(reused=True, fingerprint=now.fingerprint,
                                            reused_implementation_ns=ws.implement_report_path.stat().st_mtime_ns)
            self.db.mutate_extra_context(task_id, mark_reuse)
            self.db.add_event(task_id, "VALIDATION_REUSED", policy["reason"] + (
                "，沿用上次自测证据" if built else "，沿用上次构建与自测证据"))
            if policy.get("keep_draft") and ws.read_mr_draft().get("commit_message"):
                self.db.update_task(task_id, status=TaskStatus.WAIT_MR_APPROVAL.value, current_stage="draft_mr")
                self.db.add_event(task_id, "WAIT_MR_APPROVAL", "代码无变化，核实结果见实施报告，保留已审查的草稿")
                self._publish_state(task_id)
                return
        else:
            gate = pending_selftest(current_selftest(task, ws))

            def start_round(ctx):
                ctx["selftest_gate"] = gate
                if policy.get("scope") in rework.REUSE:
                    ctx["retest"].update(scope="full", reason="显式重跑或验证条件变化，完整回归")

            self.db.mutate_extra_context(task_id, start_round)
            if not built:
                self._data_prep.trigger_after_implement_or_on_build(
                    task_id, from_standalone_build=from_standalone_build
                )
                self._stage_build_test_with_autofix(task_id)
        self._advance_checks(task_id)

    def _code_fingerprint(self, task: Dict[str, Any], ws: TaskWorkspace) -> str:
        """当前代码的标识。暂存区有改动等无法快照的情况，退回比较送审差异。"""
        snap = rework.snapshot(task, self.config.git.ignored_untracked, ws.read_text(ws.plan_path))
        if snap:
            return snap.fingerprint
        status, diff, _ = self._collect_task_review_bundle(task, max_chars=REVIEW_DIFF_MAX_CHARS)
        return "diff:" + hashlib.sha256(f"{status}\n{diff}".encode()).hexdigest()

    def _advance_checks(self, task_id: int) -> None:
        """审查 → 自测 → 起草 MR。对当前代码已经做过的步骤不重做，需要人工决定时停下。

        extra_context.retest.review 记录审查时的代码标识，ok 表示没有阻断或人工已放行。
        """
        for _ in range(5):
            task = self.db.get_task(task_id)
            ws = self._load_workspace(task)
            if task["extra_context"].get("pending_case_changes"):
                return
            gate = current_selftest(task, ws)
            review = ((task.get("extra_context") or {}).get("retest") or {}).get("review") or {}
            if not review or review["fingerprint"] != self._code_fingerprint(task, ws):
                if self._stage_review(task_id):
                    return
            elif gate.get("status") not in ("pass", "warn", "fail"):
                if self._stage_selftest(task_id, resume=gate.get("status") == "blocked"):
                    return
            elif gate["status"] == "fail" or gate.get("key_skipped") or not review["ok"]:
                verdict = parse_review_verdict(ws.read_text(ws.review_report_path))
                self._merge_selftest(verdict, gate)
                self._wait_review_decision(task_id, ws, verdict, gate)
                return
            else:
                self._stage_draft_mr(task_id)
                return
        raise RuntimeError("[review] 审查和自测期间代码一直在变化，请确认没有其他人在改这个仓库后重跑审查")

    def _run_after_plan_approval(
        self, task_id: int, *, extra_instructions: str = ""
    ) -> None:
        try:
            task = self.db.get_task(task_id)
            if openspec_flow.enabled(task):
                # 此时还是只读参考仓，可能已被别的任务切走。锁定编码仓并切好分支后再核对代码。
                openspec_flow.approved(task, self._load_workspace(task))
            else:
                requirement_sync.sync_requirement(task_id, runner=self, automatic=True, notes=extra_instructions)
            cancel = self._get_cancel_event(task_id)
            if cancel and cancel.is_set():
                raise RuntimeError("已人工中止，未进入编码")
            if not openspec_flow.enabled(task):
                task = self.db.get_task(task_id)
                ws = self._load_workspace(task)
                cases = rework.plan_cases(ws.read_text(ws.plan_path))
                self.db.mutate_extra_context(task_id, lambda ctx: ctx.update(
                    validation_cases=cases, approval_notes=extra_instructions, retest={}, accepted_skips=[],
                    pending_case_changes=[], revision_required=[],
                ))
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
                self.db.mutate_extra_context(task_id, lambda ctx: ctx.update(selftest_gate={
                    "status": "blocked", "detail": "人工自测未通过，需重新验证",
                    "failed_ids": (ctx.get("selftest_gate") or {}).get("failed_ids", []),
                }))
                mode_tag = "全新上下文" if fresh_session else "续聊原会话"
                self.db.add_event(
                    task_id,
                    "MANUAL_SELFTEST_REJECTED",
                    f"人工自测未通过，打回编码修复（{mode_tag}）：{evidence_note[:200]}",
                )
                if fresh_session:
                    repo_path = Path(task["repo_path"])
                    _, diff_bundle, _ = self._collect_task_review_bundle(
                        task, max_chars=14000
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
                    retry_reason_label="人工本地自测打回修复",
                    retest_target=evidence_note,
                )
                self._continue_from_build_test(task_id)
                return

            self.db.mutate_extra_context(task_id, lambda ctx: ctx.update(
                selftest_gate={"status": "pass", "detail": "人工确认自测通过"}, revision_required=[]
            ))
            self.db.add_event(
                task_id, "MANUAL_SELFTEST_PASSED", "人工确认自测通过"
            )
            self._advance_checks(task_id)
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
                blocker = ignore_review_blocker(task, ws)
                if blocker:
                    self.db.add_event(task_id, "SELFTEST_BLOCKED", blocker)
                    return
                gate = current_selftest(task, ws)
                pending = gate.get("status") == "pending"
                verdict = parse_review_verdict(ws.read_text(ws.review_report_path))
                issues = [i for i in verdict.issues if not i.startswith("[P2]")]
                key_skipped = [] if pending else gate.get("key_skipped") or []
                if key_skipped:
                    issues.insert(0, f"接受关键场景 {'、'.join(key_skipped)} 未验证")
                # 人工放行的是当前这份代码，之后代码变了才重新审查。
                fingerprint = self._code_fingerprint(task, ws)
                accepted = f"人工确认放行：{note.strip() or '按本次审查记录'}\n" + "\n".join(issues)

                def accept(ctx: Dict[str, Any]) -> None:
                    ctx.setdefault("review_acceptances", []).append(accepted[:3000])
                    ctx.setdefault("retest", {})["review"] = {"fingerprint": fingerprint, "ok": True}
                    if key_skipped:
                        ctx["accepted_skips"] = sorted({*(ctx.get("accepted_skips") or []), *key_skipped})
                        ctx["selftest_gate"].pop("key_skipped", None)

                self.db.mutate_extra_context(task_id, accept)
                self.db.add_event(
                    task_id,
                    "REVIEW_P0_IGNORED",
                    f"人工选择忽略审查阻断，{'开始自测' if pending else '继续起草 MR'}：{note[:200]}",
                )
                self._advance_checks(task_id)
                return

            mode_tag = "全新上下文（防上下文腐化）" if fresh_session else "续聊原编码会话"
            self.db.add_event(
                task_id,
                "REVIEW_FIX_TRIGGERED",
                f"人工批准按独立审查意见回炉修复，采用{mode_tag}",
            )
            review_md = ws.read_text(ws.review_report_path)
            gate = current_selftest(task, ws)
            if gate.get("status") == "fail":
                review_md = f"业务自测失败，须一并核实修复：{gate['detail']}\n" + review_md
            if fresh_session:
                repo_path = Path(task["repo_path"])
                _, diff_bundle, _ = self._collect_task_review_bundle(
                    task, max_chars=14000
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
                retry_reason_label="独立代码审查打回修复",
                retest_target=f"{note}\n{review_md}",
            )
            self._continue_from_build_test(task_id)
        except Exception as exc:
            task = self.db.get_task(task_id)
            stage = task["current_stage"] if task else "review"
            self._fail_task(task_id, stage, str(exc))

    def _run_code_feedback(
        self,
        task_id: int,
        *,
        feedback: str,
        fresh_session: bool = True,
        retest_ids: Optional[List[str]] = None,
    ) -> None:
        try:
            task, _ = self._ensure_existing_branch_bound_repos(task_id)
            ws = self._load_workspace(task)
            repo_path = Path(task["repo_path"])
            fb_clean = (feedback or "").strip()
            if not fb_clean:
                raise ValueError("代码修改意见不能为空")
            mode_tag = "全新上下文" if fresh_session else "续聊原编码会话"
            self.db.add_event(
                task_id,
                "CODE_FEEDBACK_SUBMITTED",
                f"人工提交代码修改意见（{mode_tag}，"
                + (f"人工指定复测 {'、'.join(retest_ids)}" if retest_ids else "按实际改动复测")
                + f"）：{fb_clean[:240]}",
                {"feedback": fb_clean, "fresh_session": fresh_session, "retest_ids": retest_ids or []},
            )
            if fresh_session:
                _, diff_bundle, _ = self._collect_task_review_bundle(
                    task, max_chars=14000
                )
                fix_prompt = build_fix_fresh_prompt(
                    config=self.config,
                    task=task,
                    workspace=ws,
                    repo_path=repo_path,
                    reason_label="人工代码意见定点修改",
                    issue_details=fb_clean,
                    diff_bundle=diff_bundle,
                )
            else:
                fix_prompt = (
                    "用户对当前分支代码提出了以下修改意见，请逐条核实并做最小定点修复（禁止 `git commit` / `git push`）：\n\n"
                    f"{fb_clean}\n\n"
                    f"修复完成后请更新 `{ws.implement_report_path}`（报告最末尾输出 `TEST_DATA_DELTA: NONE` 或 `TEST_DATA_DELTA: <变更的测试数据类型>`），"
                    "流水台将根据本轮实际改动决定复测范围，交付仍须人工确认。"
                )
            self._stage_implement(
                task_id,
                resume_prompt=fix_prompt,
                fresh_session=fresh_session,
                skip_branch_prepare=True,
                retry_reason_label="人工代码意见定点修改",
                retest_target=fb_clean,
                retest_ids=retest_ids,
            )
            self._continue_from_build_test(task_id)
        except Exception as exc:
            task = self.db.get_task(task_id)
            stage = task["current_stage"] if task else "implement"
            self._fail_task(task_id, stage, str(exc))

    def _run_mr_triage(
        self,
        task_id: int,
        *,
        comments_text: str,
        note_ids: List[int],
        extra_note: str = "",
        automatic: bool = False,
    ) -> None:
        try:
            task = self.db.get_task(task_id)
            assert task is not None
            if not task.get("repo_path") or not Path(task["repo_path"]).exists():
                raise RepoPoolError("仓库路径不存在或已释放，无法核实 MR 评审意见")
            ws = self._load_workspace(task)
            repo_path = Path(task["repo_path"])
            _, diff_bundle, _ = self._collect_task_review_bundle(
                task, max_chars=12000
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
            repo_paths = [Path(b["repo_path"]) for b in get_task_bound_repos(task)] or [repo_path]
            before_dirty = [snapshot_dirty_fingerprint(p, self.config.git.ignored_untracked) for p in repo_paths]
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
                extra_dirs_override=[p for p in repo_paths if p != repo_path],
            )
            after_mtime = (
                ws.mr_triage_path.stat().st_mtime
                if ws.mr_triage_path.exists()
                else 0.0
            )
            if after_mtime <= before_mtime:
                triage_md = result.output_text.strip()
                if triage_md:
                    ws.write_text(ws.mr_triage_path, triage_md + "\n")
            else:
                triage_md = ws.read_text(ws.mr_triage_path).strip()
            self._assert_ai_stage_ok(
                stage="mr_triage",
                run_id=run_id,
                result=result,
                report_text=triage_md,
                require_non_empty=True,
            )
            if after_mtime > before_mtime:
                ws.touch_report_updated_at(ws.mr_triage_path)
                triage_md = ws.read_text(ws.mr_triage_path).strip()
            after_dirty = [snapshot_dirty_fingerprint(p, self.config.git.ignored_untracked) for p in repo_paths]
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

            # 自动解析结构化分流结论回填到 pending_comments（要改 / 不改 / 需问产品）
            triage_stats_hint = ""
            try:
                triage_map = parse_mr_triage_markdown(triage_md, [{"note_id": i} for i in note_ids])
                matched_t = 0

                def apply_results(extra):
                    nonlocal matched_t
                    watch = extra.setdefault("mr_watch", {})
                    watch["triage_report_ids"] = note_ids
                    watch["pending_comments"], matched_t = apply_triage_to_comments(
                        watch.get("pending_comments") or [], triage_map)

                self.db.mutate_extra_context(task_id, apply_results)
                if triage_map:
                    cnt_fix = sum(1 for v in triage_map.values() if v.get("decision") == "fix")
                    cnt_wont = sum(1 for v in triage_map.values() if v.get("decision") == "wontfix")
                    cnt_ask = sum(
                        1
                        for v in triage_map.values()
                        if v.get("decision") in ("ask_product", "partial_ask")
                    )
                    triage_stats_hint = (
                        f"（结构化分流 {matched_t} 条：建议改 {cnt_fix} · 不改 {cnt_wont} · 需问产品 {cnt_ask}）"
                    )
            except Exception as exc:
                self.db.add_event(task_id, "MR_TRIAGE_PARSE_FAILED", f"核实结论未写入，请手动重试（{type(exc).__name__}）")

            self.db.add_event(
                task_id,
                "MR_TRIAGE_DONE",
                f"已完成 {len(note_ids)} 条 MR 评审意见只读核实（未修改任何代码）{triage_stats_hint}",
                {"note_ids": note_ids},
            )
            self._publish_state(task_id)

            if automatic:
                return  # 后台预处理只更新工作台，不额外向外发送报告。
            latest = self.db.get_task(task_id) or task
            pending = ((latest.get("extra_context") or {}).get("mr_watch") or {}).get("pending_comments") or []
            plan = rework.mr_retest_plan(
                [c for c in pending if (c.get("triage") or {}).get("decision") != "wontfix"], latest)
            retest_hint = ("🧪 部分评论影响未明确，业务改动完整回归\n" if plan["uncertain"] else
                           f"🧪 建议复测 {'、'.join(plan['ids'])}，修复后按实际影响补充\n" if plan["ids"] else "")
            clean_triage = strip_triage_json_block(triage_md) or triage_md
            preview = clean_triage[:2200]
            if len(clean_triage) > 2200:
                preview += "\n\n...(完整依据请回复「看核实」分段阅读或点下方阅读页)"
            self._notify(
                task_id,
                f"【MR 评审核实结论（只读）】#{task['zentao_id']} {task['title']}\n"
                f"已核实 {len(note_ids)} 条评审意见（未修改代码）{triage_stats_hint}：\n\n"
                f"{preview}\n\n"
                f"👉 可前往控制台一键给「不改项」回复并 Resolve、把「需问产品项」发钉钉确认，口径齐后一次性合并修复；或直接引用回复要改的序号\n"
                f"{retest_hint}"
                f"📄 完整核实报告阅读页：{self._doc_url(task_id, 'mr_triage')}\n"
                f"控制台：{self._task_url(task_id)}",
            )
        except Exception as exc:
            err = str(exc)[:400]
            self.db.add_event(task_id, "MR_TRIAGE_FAILED", f"MR 评审意见只读核实失败：{err}")
            self._publish_state(task_id)
            if automatic:
                return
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
        retest_ids: Optional[List[str]] = None,
        mr_retest: Optional[dict] = None,
    ) -> None:
        try:
            task = self.db.get_task(task_id)
            assert task is not None
            if not task.get("repo_path") or not Path(task["repo_path"]).exists():
                raise RepoPoolError("仓库路径不存在或已释放，无法修复 MR 评审意见")
            ws = self._load_workspace(task)
            repo_path = Path(task["repo_path"])
            _, diff_bundle, _ = self._collect_task_review_bundle(task, max_chars=14000)
            mode_tag = "全新上下文" if fresh_session else "续聊原编码会话"
            note_tag = (
                f"；补充说明：{extra_note.strip()[:200]}" if extra_note.strip() else ""
            )
            self.db.add_event(
                task_id,
                "MR_FIX_STARTED",
                f"开始按 {len(note_ids)} 条 GitLab MR 评审意见合并修复（{mode_tag}，修完将停在闸门 B）{note_tag}",
                {"note_ids": note_ids, "extra_note": extra_note.strip()},
            )
            triage_summary = strip_triage_json_block(ws.read_text(ws.mr_triage_path))
            watch_now = (task.get("extra_context") or {}).get("mr_watch") or {}
            if "triage_report_ids" in watch_now and watch_now["triage_report_ids"] != note_ids:
                triage_summary = ""  # 仅整批一致时带入全文，避免增量报告的序号错配。逐条结论仍随 comments_text 传递。
            product_answers = str(watch_now.get("product_answers") or "").strip()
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
                    triage_summary=triage_summary,
                    product_answers=product_answers,
                )
            else:
                triage_part = (
                    f"\n先前只读核实结论参考：\n{triage_summary[:3500]}\n"
                    if triage_summary.strip()
                    else ""
                )
                ans_part = (
                    f"\n产品最新确认口径（必须严格遵守）：\n{product_answers[:3500]}\n"
                    if product_answers
                    else ""
                )
                note_part = f"\n补充说明：{extra_note.strip()}\n" if extra_note.strip() else ""
                fix_prompt = (
                    "GitLab MR 收到以下评审意见，请逐条核实并做最小定点修复（不提交、不 push）：\n\n"
                    f"{comments_text}\n{triage_part}{ans_part}{note_part}"
                )
            self._stage_implement(
                task_id,
                resume_prompt=fix_prompt,
                fresh_session=fresh_session,
                skip_branch_prepare=True,
                retry_reason_label=f"GitLab MR 评审意见修复（{len(note_ids)} 条）",
                retest_target=f"{extra_note}\n{product_answers}\n{comments_text}",
                retest_ids=retest_ids,
                mr_retest=mr_retest or dict(manual=bool(retest_ids), required=["1.1"], uncertain=[]),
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
        if task["extra_context"].get("pending_case_changes"):
            self.db.add_event(task_id, "CASE_DECISION_REQUIRED", "请先确认编码提出的验收修订")
            return
        start_stage = (stage or task.get("current_stage") or "intake").lower()
        try:
            if openspec_flow.enabled(task) and start_stage not in ("intake", "clarify", "analyze"):
                openspec_flow.approved(task, self._load_workspace(task))
            if start_stage == "intake":
                self._stage_intake(task_id)
                self._stage_clarify(task_id, feedback=feedback, resume=False)
                self._stage_analyze(task_id, feedback=feedback, resume=False)
            elif start_stage == "clarify":
                self._stage_clarify(
                    task_id, feedback=feedback, resume=resume_session
                )
                self._stage_analyze(
                    task_id, feedback=feedback, resume=resume_session
                )
            elif start_stage == "analyze":
                self._stage_analyze(
                    task_id, feedback=feedback, resume=resume_session
                )
            elif start_stage == "implement":
                extra_ctx = task.get("extra_context") or {}
                saved_retry = extra_ctx.get("pending_implement_retry")
                saved_prompt = (
                    str(saved_retry.get("prompt") or "").strip()
                    if isinstance(saved_retry, dict)
                    else ""
                )
                fb_clean = feedback.strip()
                if saved_prompt and (not fb_clean or resume_session):
                    merged_prompt = (
                        f"{saved_prompt}\n\n## 本次重跑补充说明\n{fb_clean}\n"
                        if fb_clean
                        else saved_prompt
                    )
                    label = str(saved_retry.get("reason_label") or "上次定向修复").strip()
                    self.db.add_event(
                        task_id,
                        "IMPLEMENT_RETRY_RESTORED",
                        f"检测到上次未完成的「{label}」上下文，已自动沿用该修复任务继续重跑",
                    )
                    self._stage_implement(
                        task_id,
                        resume_prompt=merged_prompt,
                        fresh_session=bool(saved_retry.get("fresh_session", True)),
                        skip_branch_prepare=bool(
                            saved_retry.get("skip_branch_prepare", True)
                        ),
                        retry_reason_label=label,
                    )
                else:
                    if saved_prompt:
                        self._clear_pending_implement_retry(task_id)
                    ws_cur = self._load_workspace(task)
                    build_rep = (
                        ws_cur.read_text(ws_cur.build_test_report_path)
                        if ws_cur.build_test_report_path.exists()
                        else ""
                    )
                    has_unfixed_build_fail = (
                        task.get("status") == TaskStatus.FAILED.value
                        and task.get("current_stage") == "build_test"
                        and "FAILED 未通过" in build_rep
                    )
                    if has_unfixed_build_fail:
                        repo_p = Path(task["repo_path"])
                        eng_now = self.resolve_stage_engine(task, "implement")
                        usable_sid = (
                            self._resolve_reusable_session_id(
                                task_id,
                                stage="implement",
                                target_engine=eng_now.engine,
                                raw_sid=(task.get("session_map") or {}).get("implement"),
                            )
                            if resume_session
                            else None
                        )
                        if usable_sid:
                            note_block = (
                                f"\n\n## 用户补充修复指令（最高优先级）\n{fb_clean}\n"
                                if fb_clean
                                else ""
                            )
                            fix_p = (
                                "最新一轮确定性构建/单测门禁（BUILD_TEST）未通过，请基于下方真实构建报告定位并做最小修复（不提交、不 push）：\n\n"
                                f"{build_rep[-4000:]}{note_block}\n\n"
                                f"修复完成后请更新 `{ws_cur.implement_report_path}`，流水台将自动重跑 BUILD_TEST。"
                            )
                            self._stage_implement(
                                task_id,
                                resume_prompt=fix_p,
                                fresh_session=False,
                                skip_branch_prepare=True,
                                retry_reason_label="带构建报错续聊回编码修复",
                            )
                        else:
                            _, diff_b = collect_review_diff_bundle(
                                repo_p, self.config.git.ignored_untracked, max_chars=12000
                            )
                            fix_p = build_fix_fresh_prompt(
                                config=self.config,
                                task=task,
                                workspace=ws_cur,
                                repo_path=repo_p,
                                reason_label="构建/单测门禁未通过（回到编码阶段定点修复）",
                                issue_details=build_rep[-4500:],
                                diff_bundle=diff_b,
                                user_note=fb_clean,
                            )
                            self._stage_implement(
                                task_id,
                                resume_prompt=fix_p,
                                fresh_session=True,
                                skip_branch_prepare=True,
                                retry_reason_label="带构建报错开新会话定点修复",
                            )
                    else:
                        resume_prompt = fb_clean if (resume_session and fb_clean) else None
                        self._stage_implement(
                            task_id,
                            extra_instructions="" if resume_prompt else feedback,
                            resume_prompt=resume_prompt,
                            retest_target=fb_clean or None,
                        )
                self._continue_from_build_test(task_id)
            elif start_stage == "build_test":
                self._continue_from_build_test(
                    task_id, from_standalone_build=True
                )
            elif start_stage == "selftest":
                paused = self._stage_selftest(
                    task_id, feedback=feedback, resume=resume_session
                )
                if not paused:
                    self._advance_checks(task_id)
            elif start_stage == "review":
                self.db.mutate_extra_context(
                    task_id, lambda ctx: (ctx.get("retest") or {}).pop("review", None)
                )
                self._advance_checks(task_id)
            elif start_stage == "draft_mr":
                self._stage_draft_mr(task_id)
            elif start_stage == "deliver":
                if blocker := selftest_blocker(task):
                    raise RuntimeError(blocker)
                # 交付阶段禁止绕过人工闸门静默自动 push/写禅道，重跑统一安全退回闸门 B 待人工确认
                self.db.update_task(
                    task_id,
                    status=TaskStatus.WAIT_MR_APPROVAL.value,
                    current_stage="draft_mr",
                    error_message="",
                )
                self.db.add_event(
                    task_id,
                    "DELIVER_RETURNED_TO_GATE_B",
                    "已从交付中断态安全退回闸门 B（WAIT_MR_APPROVAL），请在核实变更文件与禅道备注勾选后点击批准交付",
                )
                self._publish_state(task_id)
                cur_t = self.db.get_task(task_id)
                if cur_t:
                    self._notify(
                        task_id,
                        f"【已退回闸门B待确认】#{cur_t['zentao_id']} {cur_t['title']}\n"
                        f"为防止重复推送或重复写入禅道备注，交付阶段重跑已安全退回闸门 B，请核实后确认批准交付：\n"
                        f"{format_next_actions_menu(TaskStatus.WAIT_MR_APPROVAL.value, cur_t['zentao_id'])}\n"
                        f"控制台：{self._task_url(task_id)}",
                    )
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

        def _upd(extra: Dict[str, Any]) -> None:
            watermarks = dict(extra.get("session_cost_watermarks") or {})
            prev = 0.0
            try:
                prev = float(watermarks.get(session_id) or 0.0)
            except (TypeError, ValueError):
                prev = 0.0
            watermarks[session_id] = max(prev, float(raw_session_cost))
            extra["session_cost_watermarks"] = watermarks

        self.db.mutate_extra_context(task_id, _upd)

    def _record_and_check_file_conflicts(
        self, task_id: int, *, files: List[str], field_key: str, stage_label: str
    ) -> List[Dict[str, Any]]:
        task = self.db.get_task(task_id)
        if not task:
            return []
        conflicts = detect_cross_task_file_conflicts(
            self.db,
            current_task_id=task_id,
            project=task["project"],
            target_projects=get_task_target_projects(
                task, known_project_names(self.config)
            ),
            candidate_files=files,
        )

        def _upd(extra: Dict[str, Any]) -> None:
            extra[field_key] = files[:80]
            extra["file_conflicts"] = conflicts

        self.db.mutate_extra_context(task_id, _upd)
        if conflicts:
            brief = "；".join(
                f"#{c['zentao_id']}({c.get('status_label') or c['status']}): {', '.join(c['overlap_files'][:3])}"
                for c in conflicts[:3]
            )
            self.db.add_event(
                task_id,
                "FILE_CONFLICT_WARN",
                f"[{stage_label}] 跨单改同文件预警（不阻断开工，建议关注合并顺序）：{brief}",
                {"conflicts": conflicts},
            )
        return conflicts

    def _clear_stage_session(self, task_id: int, stage: str) -> None:
        task = self.db.get_task(task_id)
        if not task:
            return
        smap = dict(task.get("session_map") or {})
        if stage in smap:
            smap.pop(stage, None)
            self.db.update_task(task_id, session_map=smap)

    def _resolve_reusable_session_id(
        self,
        task_id: int,
        *,
        stage: str,
        target_engine: str,
        raw_sid: Optional[str],
    ) -> Optional[str]:
        """校验 session_map 中的会话 ID 是否属于当前引擎，避免运行中切引擎导致跨引擎续聊报错。"""
        sid = str(raw_sid or "").strip()
        if not sid:
            return None
        runs = self.db.list_step_runs(task_id)
        matched = [r for r in runs if str(r.get("session_id") or "").strip() == sid]
        if not matched:
            return sid
        success_runs = [r for r in matched if r.get("status") == "SUCCESS"]
        owner_run = (
            min(success_runs, key=lambda r: int(r.get("id") or 0))
            if success_runs
            else min(matched, key=lambda r: int(r.get("id") or 0))
        )
        owner_engine = str(owner_run.get("engine") or "").strip().lower()
        target_norm = (target_engine or "").strip().lower()
        if owner_engine and target_norm and owner_engine != target_norm:
            self._clear_stage_session(task_id, stage)
            self.db.add_event(
                task_id,
                "SESSION_ENGINE_MISMATCH",
                f"[{stage}] 检测到旧会话 {sid[:12]} 属于引擎 {owner_engine}，与当前引擎 {target_norm} 不兼容，已自动清理并改用全新会话",
                {
                    "stage": stage,
                    "session_id": sid,
                    "owner_engine": owner_engine,
                    "target_engine": target_norm,
                },
            )
            return None
        return sid

    def _save_pending_implement_retry(
        self,
        task_id: int,
        *,
        prompt: str,
        fresh_session: bool,
        skip_branch_prepare: bool,
        reason_label: str = "",
    ) -> None:
        if not prompt.strip():
            return

        def _upd(extra: Dict[str, Any]) -> None:
            extra["pending_implement_retry"] = {
                "prompt": prompt,
                "fresh_session": bool(fresh_session),
                "skip_branch_prepare": bool(skip_branch_prepare),
                "reason_label": reason_label.strip() or "定向修复",
            }

        self.db.mutate_extra_context(task_id, _upd)

    def _clear_pending_implement_retry(self, task_id: int) -> None:
        def _upd(extra: Dict[str, Any]) -> None:
            extra.pop("pending_implement_retry", None)

        self.db.mutate_extra_context(task_id, _upd)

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
        timeout_policy: Optional[Callable[[float], Optional[str]]] = None,
        existing_run_id: Optional[int] = None,
        cwd_override: Optional[Path] = None,
        extra_dirs_override: Optional[List[Path]] = None,
        cancel_event_override: Optional[threading.Event] = None,
    ) -> tuple[int, EngineResult]:
        self._check_task_budget_fuse(task_id, stage)
        raw_model = (eng_cfg.model or "").strip()
        model_alias_note = ""
        preflight_model_err = ""
        avail_models_for_log: List[Dict[str, Any]] = []
        if (
            self.model_catalog is not None
            and (eng_cfg.engine or "").strip().lower() in ("agy", "codex")
            and raw_model
        ):
            m_res = self.model_catalog.resolve_model(eng_cfg.engine, raw_model)
            if m_res.get("ok"):
                resolved_m = str(m_res.get("resolved_model") or raw_model).strip()
                if resolved_m and resolved_m != raw_model:
                    model_alias_note = (
                        f"模型名已自动对齐为稳定 ID: {raw_model} -> {resolved_m}"
                    )
                    eng_cfg = eng_cfg.model_copy(update={"model": resolved_m})
            else:
                preflight_model_err = str(
                    m_res.get("error") or f"模型不可用: {raw_model}"
                )
                avail_models_for_log = list(m_res.get("available_models") or [])

        prompt += usage_hint(eng_cfg)
        run_id = existing_run_id or self.db.create_step_run(
            task_id=task_id,
            stage=stage,
            engine=eng_cfg.engine,
            model=eng_cfg.model,
        )
        log_dir = Path(self.config.paths.log_dir)
        log_file = log_dir / f"task-{task_id}-{stage}-{run_id}.log"
        trace_file = log_dir / f"task-{task_id}-{stage}-{run_id}.events.jsonl"
        try:
            # 完整提示词落盘（与日志同目录，已 gitignore），供控制台「提示词」按钮查看
            log_dir.mkdir(parents=True, exist_ok=True)
            prompt_file_path(log_file).write_text(prompt, encoding="utf-8")
        except OSError:
            pass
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
        if preflight_model_err:
            ts_now = time.strftime("%Y-%m-%d %H:%M:%S")
            cmd_disp = f"{eng_cfg.engine} --model {raw_model!r} (启动前模型目录校验阻断)"
            lines = [
                f"[{ts_now}] 启动前模型校验失败: {preflight_model_err}",
                f"[{ts_now}] 当前 {eng_cfg.engine} 可用模型列表:",
            ]
            for m in avail_models_for_log:
                lines.append(f"  {m.get('id', '')}\t{m.get('name', '')}")
            try:
                log_dir.mkdir(parents=True, exist_ok=True)
                log_file.write_text("\n".join(lines) + "\n", encoding="utf-8")
            except OSError:
                pass
            tw.emit("error", preflight_model_err, cmd_disp)
            return run_id, EngineResult(
                exit_code=2,
                output_text="",
                command_display=cmd_disp,
                log_path=str(log_file),
                trace_path=str(trace_file),
                session_id=resume_session_id or "",
                cost_usd=0.0,
                raw_session_cost_usd=0.0,
                duration_ms=0,
                error_summary=preflight_model_err,
                cancelled=False,
                permission_denials=[],
                tool_calls=0,
                budget_exceeded=False,
                fuse_reason="",
                assistant_chunks=[],
            )
        if model_alias_note:
            tw.emit("system", model_alias_note)

        def _on_progress(msg: str) -> None:
            self.db.update_step_run(run_id, summary=msg[:240])
            self.bus.publish(
                task_id, "progress", {"run_id": run_id, "stage": stage, "summary": msg[:240]}
            )

        def _save_session_if_engine_matches(sid: str) -> None:
            if not sid or stage in ("acceptance", plan_review.STAGE, "spec_question"):
                return
            latest = self.db.get_task(task_id)
            if not latest:
                return
            cur_engine = self.resolve_stage_engine(latest, stage).engine
            if cur_engine != eng_cfg.engine:
                return
            self.db.save_stage_session(task_id, stage, sid)

        def _on_session(sid: str) -> None:
            self.db.update_step_run(run_id, session_id=sid)
            _save_session_if_engine_matches(sid)

        prior_session_cost = self._get_session_cost_watermark(
            task_id, resume_session_id
        )
        extra_dirs: List[Path] = []
        if eng_cfg.engine.strip().lower() == "codex":
            # --add-dir 是写授权。公共脚本、只读参考仓、造数时的业务仓只需可读。
            if not eng_cfg.readonly and stage in ("implement", "selftest") and not cwd_override:
                extra_dirs = [Path(row["path"]) for row in self.db.list_task_locked_slots(task_id)]
        elif stage != "acceptance" and self.config.paths.agent_root_dir:
            extra_dirs.append(Path(self.config.paths.agent_root_dir))
        if extra_dirs_override and eng_cfg.engine.strip().lower() != "codex":
            for p in extra_dirs_override:
                if p and p not in extra_dirs:
                    extra_dirs.append(p)
        result = run_engine(
            eng_cfg,
            stage=stage,
            prompt=prompt,
            cwd=cwd_override or repo_path,
            log_file=log_file,
            task=task,
            workspace=workspace,
            extra_add_dirs=extra_dirs or None,
            resume_session_id=resume_session_id,
            trace_writer=tw,
            on_progress=_on_progress,
            on_session=_on_session,
            cancel_event=cancel_event_override or self._get_cancel_event(task_id),
            prior_session_cost_usd=prior_session_cost,
            timeout_policy=timeout_policy,
        )
        if result.session_id:
            _save_session_if_engine_matches(result.session_id)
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
        allow_denials: bool = False,
    ) -> None:
        """allow_denials 只给自测用：它有逐项打卡判定，被拒的场景会标受阻，不需要整轮作废。"""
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

        if result.permission_denials and not allow_denials:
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

            known_projs = known_project_names(self.config)
            extra_mut = dict(extra)
            pref_slots: Dict[str, str] = dict(extra_mut.get("preferred_slots") or {})
            if task.get("repo_slot") and task.get("project"):
                pref_slots.setdefault(str(task["project"]), str(task["repo_slot"]))

            # 自动初判目标项目（待办池入台或显式开启自动识别时，结合禅道标题+正文初判）
            preset_targets = normalize_project_list(
                extra_mut.get("target_projects"), known_projs
            )
            if preset_targets:
                target_projects = preset_targets
            elif extra_mut.get("auto_detect_project") or extra_mut.get("source") == "zentao_inbox":
                target_projects = infer_projects_from_text(
                    title,
                    zentao_md,
                    projects=self.config.projects,
                    default_project=task["project"],
                )
                target_projects = normalize_project_list(
                    target_projects, known_projs, fallback_project=task["project"]
                )
            else:
                target_projects = normalize_project_list(
                    [task["project"]], known_projs, fallback_project=task["project"]
                )
            primary_project = target_projects[0] if target_projects else task["project"]

            # 只读阶段（1.接单 -> 2.需求解读 -> 3.方案）绝不抢占独占写锁！仅挑选本地已存在的只读参考目录
            slots_live = self.repo_pool.list_slots_with_live_status()
            primary_ref, all_refs = resolve_readonly_reference_repos(
                self.config, slots_live, primary_project
            )
            if primary_ref is None:
                raise RepoPoolError(
                    f"仓库池中没有本地已存在的克隆仓库目录，无法开展只读分析（目标项目：{primary_project}）"
                )

            branch_name = task.get("branch_name") or build_branch_name(
                author=self.config.git.branch_author,
                item_type=task["item_type"],
                zentao_id=task["zentao_id"],
                title=title,
            )

            ws = TaskWorkspace.ensure(
                self.config.paths.agent_workspace_root,
                item_type=task["item_type"],
                zentao_id=task["zentao_id"],
                title=title,
                project=primary_project,
                branch=branch_name,
                existing_dir=task.get("workspace_dir"),
                instance_id=task["id"] if openspec_flow.enabled(task) else None,
            )
            zentao_md = hydrate_zentao_markdown_images(
                zentao_md,
                task_id=task_id,
                workspace=ws,
                zentao_api_script=self.config.paths.zentao_api_script,
            )
            docs = seafile_docs.fetch_docs(
                zentao_md,
                script=self.config.paths.seafile_download_script,
                target_dir=ws.docs_dir / "attachments",
            )
            zentao_md = seafile_docs.add_section(zentao_md, docs)
            ws.write_text(ws.zentao_md_path, zentao_md)

            extra_mut["target_projects"] = target_projects
            extra_mut["readonly_ref_slot"] = primary_ref["name"]
            extra_mut["project_ref_paths"] = {
                proj: s["path"] for proj, s in all_refs.items()
            }
            if pref_slots:
                extra_mut["preferred_slots"] = pref_slots

            # 若此前该任务未锁定任何槽位，保持 repo_slot=None（免锁只读态）；若重跑 intake 时本单已持有槽位锁则保留
            held_slots = self.db.list_task_locked_slots(task_id)
            keep_slot = held_slots[0]["name"] if held_slots else None
            keep_path = held_slots[0]["path"] if held_slots else primary_ref["path"]

            self.db.update_task(
                task_id,
                title=title,
                project=primary_project,
                zentao_data=zentao_data,
                repo_slot=keep_slot,
                repo_path=keep_path,
                branch_name=branch_name,
                workspace_dir=str(ws.dir),
                extra_context=extra_mut,
            )
            proj_disp = "+".join(target_projects)
            lock_note = (
                f"已持有槽位 {keep_slot}"
                if keep_slot
                else f"免锁只读参考 {primary_ref['name']}，待批准方案后锁定编码仓"
            )
            doc_note = f"，已下载附件 {len(docs)} 份" if docs else ""
            summary = f"已接单《{title}》（初判项目：{proj_disp}，{lock_note}，计划分支：{branch_name}{doc_note}）"
            self.db.finish_step_run(run_id, status="SUCCESS", exit_code=0, summary=summary)
            self.db.add_event(task_id, "INTAKE_DONE", summary)
        except Exception as exc:
            self.db.finish_step_run(
                run_id, status="FAILED", exit_code=1, summary=str(exc)[:400]
            )
            raise

    def _stage_clarify(
        self, task_id: int, *, feedback: str = "", resume: bool = False, syncing: bool = False
    ) -> None:
        """阶段 2：用几句大白话 + Mermaid 流程图重写产品需求（只读，允许轻查代码术语，自动往下进方案分析）。"""
        task = self.db.get_task(task_id)
        assert task is not None
        if openspec_flow.enabled(task):
            return  # 需求解读与方案由同一次分析生成
        ws = self._load_workspace(task)
        has_git_repo = bool(
            task.get("repo_path") and (Path(task["repo_path"]) / ".git").exists()
        )
        repo_path = (
            Path(task["repo_path"])
            if (task.get("repo_path") and Path(task["repo_path"]).exists())
            else ws.dir
        )

        if not syncing:
            self.db.update_task(
                task_id,
                status=TaskStatus.CLARIFYING.value,
                current_stage="clarify",
                error_message="",
            )
        eng_cfg = self.resolve_stage_engine(task, "clarify")
        eng_cfg.readonly = True

        raw_prev_sid = (task.get("session_map") or {}).get("clarify") if resume else None
        prev_sid = self._resolve_reusable_session_id(
            task_id,
            stage="clarify",
            target_engine=eng_cfg.engine,
            raw_sid=raw_prev_sid,
        )
        effective_feedback = feedback.strip()
        if not effective_feedback:
            prev_sid = None

        prompt = build_clarify_prompt(
            config=self.config,
            task=task,
            workspace=ws,
            repo_path=repo_path,
            feedback=effective_feedback,
        )

        before_dirty = (
            snapshot_dirty_fingerprint(repo_path, self.config.git.ignored_untracked)
            if has_git_repo
            else ""
        )
        prev_req_backup = (
            ws.read_text(ws.requirement_path) if ws.requirement_path.exists() else ""
        )
        before_mtime = (
            ws.requirement_path.stat().st_mtime if ws.requirement_path.exists() else 0.0
        )

        run_id, result = self._execute_ai_step(
            task_id=task_id,
            stage="clarify",
            eng_cfg=eng_cfg,
            prompt=prompt,
            repo_path=repo_path,
            task=task,
            workspace=ws,
            resume_session_id=prev_sid,
        )
        if prev_sid and result.exit_code != 0 and is_missing_session_error(
            f"{result.error_summary}\n{result.output_text}"
        ):
            self.db.finish_step_run(
                run_id,
                status="FAILED",
                exit_code=result.exit_code,
                summary="原需求解读会话不存在或已失效，已自动清理旧会话 ID 并改用全新会话重跑",
                command=result.command_display,
                session_id="",
                cost_usd=result.cost_usd,
                duration_ms=result.duration_ms,
            )
            self._clear_stage_session(task_id, "clarify")
            self.db.add_event(
                task_id,
                "SESSION_RESET_FALLBACK",
                f"[clarify] 原会话 {prev_sid[:12]} 不存在或已失效，已自动清理并改用全新会话继续",
            )
            prev_sid = None
            run_id, result = self._execute_ai_step(
                task_id=task_id,
                stage="clarify",
                eng_cfg=eng_cfg,
                prompt=prompt,
                repo_path=repo_path,
                task=task,
                workspace=ws,
                resume_session_id=None,
            )

        clean_req = (result.output_text or "").strip()
        after_mtime = (
            ws.requirement_path.stat().st_mtime if ws.requirement_path.exists() else 0.0
        )
        quota_in_req = detect_quota_or_rate_limit_error(
            clean_req
        ) or detect_quota_or_rate_limit_error(
            ws.read_text(ws.requirement_path) if after_mtime > before_mtime else ""
        )
        if syncing and not result.exit_code and not quota_in_req:
            candidate = ws.read_text(ws.requirement_path) if after_mtime > before_mtime else clean_req
            if not requirement_sync.complete(candidate):
                result.exit_code = 1
                result.error_summary = "未同时返回需求解读正文和完整的 Mermaid 业务流程图"
            self._assert_ai_stage_ok(
                stage="clarify", run_id=run_id, result=result, report_text=candidate
            )
        if result.exit_code != 0 or quota_in_req:
            if after_mtime > before_mtime and prev_req_backup.strip():
                ws.write_text(ws.requirement_path, prev_req_backup, stamp_updated_at=False)
            if quota_in_req and result.exit_code == 0:
                result.exit_code = 1
                result.error_summary = (
                    f"AI 引擎触发额度/限流限制（已保留原需求解读不被覆盖）：{quota_in_req}"
                )
            self._assert_ai_stage_ok(
                stage="clarify",
                run_id=run_id,
                result=result,
                report_text="",
                require_non_empty=True,
            )

        if after_mtime <= before_mtime and clean_req:
            if (
                len(prev_req_backup.strip()) >= 150
                and len(clean_req) < 60
                and "#" not in clean_req
            ):
                result.exit_code = 1
                result.error_summary = (
                    f"AI 返回需求解读内容异常过短（{len(clean_req)}字），已保护原 docs/requirement.md 不被覆盖：{clean_req}"
                )
            else:
                ws.write_text(ws.requirement_path, clean_req + "\n")

        req_final = ws.read_text(ws.requirement_path)
        self._assert_ai_stage_ok(
            stage="clarify",
            run_id=run_id,
            result=result,
            report_text=req_final,
            require_non_empty=True,
        )
        if after_mtime > before_mtime:
            ws.touch_report_updated_at(ws.requirement_path)
            req_final = ws.read_text(ws.requirement_path)

        after_dirty = (
            snapshot_dirty_fingerprint(repo_path, self.config.git.ignored_untracked)
            if has_git_repo
            else ""
        )
        if has_git_repo and after_dirty != before_dirty:
            self.db.add_event(
                task_id,
                "READONLY_WARN",
                "检测到只读需求解读阶段工作区文件列表出现变化，请核实仓库状态",
            )

        cost_tag = f"（${result.cost_usd:.3f}）" if result.cost_usd > 0 else ""
        summary = f"大白话需求解读与流程图已写入 {ws.requirement_path}{cost_tag}"
        self.db.finish_step_run(
            run_id,
            status="SUCCESS",
            exit_code=0,
            summary=summary,
            command=result.command_display,
            session_id=result.session_id,
            cost_usd=result.cost_usd,
            duration_ms=result.duration_ms,
        )
        self.db.add_event(task_id, "CLARIFY_DONE", summary)
        if not syncing and prev_req_backup:
            diff = requirement_sync.changes(prev_req_backup, req_final)
            if diff:
                self.db.add_event(task_id, "REQUIREMENT_EDITED", "重新生成了需求解读和流程图", {"diff": diff})
        self._publish_state(task_id)

    def _stage_analyze(
        self, task_id: int, *, feedback: str = "", resume: bool = False
    ) -> None:
        task = self.db.get_task(task_id)
        assert task is not None
        if not task.get("repo_path"):
            raise RepoPoolError("尚未分配仓库，请先执行 INTAKE 阶段")

        if openspec_flow.enabled(task):
            openspec_flow.analyze(self, task, feedback, resume)
            return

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

        raw_prev_sid = (task.get("session_map") or {}).get("analyze") if resume else None
        prev_sid = self._resolve_reusable_session_id(
            task_id,
            stage="analyze",
            target_engine=eng_cfg.engine,
            raw_sid=raw_prev_sid,
        )
        history_messages = [
            m for m in self.db.list_messages(task_id) if m.get("stage") == "analyze"
        ]

        # 防失忆补偿：若上次用户刚发完回复但本轮因熔断/异常失败，用户点「重跑 analyze」且未重填指令时，自动续接最后那条未完成的用户回复
        effective_feedback = feedback.strip()
        feedback_ts = ""
        if effective_feedback:
            feedback_ts = utc_now_iso()
            self.db.add_message(
                task_id,
                stage="analyze",
                role="user",
                content=effective_feedback,
                session_id=prev_sid or "",
                created_at=feedback_ts,
            )
            history_messages.append(
                {
                    "stage": "analyze",
                    "role": "user",
                    "content": effective_feedback,
                    "created_at": feedback_ts,
                }
            )
        elif resume and history_messages and history_messages[-1].get("role") == "user":
            effective_feedback = str(history_messages[-1].get("content") or "").strip()
            feedback_ts = str(history_messages[-1].get("created_at") or "")

        chat_round = bool(prev_sid and effective_feedback)
        if chat_round:
            prompt = build_plan_chat_resume_prompt(
                workspace=ws,
                user_message=effective_feedback,
                message_at=feedback_ts,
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
                feedback_at=feedback_ts,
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
        if prev_sid and result.exit_code != 0 and is_missing_session_error(
            f"{result.error_summary}\n{result.output_text}"
        ):
            self.db.finish_step_run(
                run_id,
                status="FAILED",
                exit_code=result.exit_code,
                summary="原会话不存在或已失效，已自动清理旧会话 ID 并改用全新会话重跑",
                command=result.command_display,
                session_id="",
                cost_usd=result.cost_usd,
                duration_ms=result.duration_ms,
            )
            self._clear_stage_session(task_id, "analyze")
            self.db.add_event(
                task_id,
                "SESSION_RESET_FALLBACK",
                f"[analyze] 原会话 {prev_sid[:12]} 不存在或已失效，已自动清理并改用全新会话继续",
            )
            prev_sid = None
            prompt = build_analyze_prompt(
                config=self.config,
                task=task,
                workspace=ws,
                repo_path=repo_path,
                feedback=effective_feedback,
                feedback_at=feedback_ts,
                history_messages=history_messages,
            )
            run_id, result = self._execute_ai_step(
                task_id=task_id,
                stage="analyze",
                eng_cfg=eng_cfg,
                prompt=prompt,
                repo_path=repo_path,
                task=task,
                workspace=ws,
                resume_session_id=None,
            )
        chat_reply, clean_plan = split_chat_reply_and_plan(result.output_text)
        after_mtime = ws.plan_path.stat().st_mtime if ws.plan_path.exists() else 0.0

        # 强保护：若本轮执行失败或返回限额/限流错误，绝不覆盖已有 docs/plan.md（并恢复意外覆写）
        quota_in_plan = detect_quota_or_rate_limit_error(clean_plan) or detect_quota_or_rate_limit_error(
            ws.read_text(ws.plan_path) if after_mtime > before_mtime else ""
        )
        if result.exit_code != 0 or quota_in_plan:
            if after_mtime > before_mtime and prev_plan_backup.strip():
                ws.write_text(ws.plan_path, prev_plan_backup, stamp_updated_at=False)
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
        if after_mtime > before_mtime:
            ws.touch_report_updated_at(ws.plan_path)

        after_dirty = snapshot_dirty_fingerprint(
            repo_path, self.config.git.ignored_untracked
        )
        if after_dirty != before_dirty:
            self.db.add_event(
                task_id,
                "READONLY_WARN",
                "检测到只读分析阶段工作区文件列表出现变化，请核实仓库状态",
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
        review = None
        if self.config.plan_review.auto and not chat_round:
            review = plan_review.run_plan_review(
                self, task, ws, repo_path,
                author_cfg=eng_cfg, session_id=result.session_id, trigger="auto",
            )
        self._finish_plan_stage(
            task_id,
            ws,
            eng_cfg=eng_cfg,
            prev_plan=prev_plan_backup,
            source="方案续聊" if effective_feedback else "重新分析",
            chat_reply=chat_reply,
            session_id=result.session_id,
            is_revision=bool(effective_feedback),
            review=review,
        )

    def _finish_plan_stage(
        self,
        task_id: int,
        ws: TaskWorkspace,
        *,
        eng_cfg: StageEngineConfig,
        prev_plan: str,
        source: str,
        chat_reply: str,
        session_id: str,
        is_revision: bool,
        review: Optional[Dict[str, Any]] = None,
    ) -> None:
        """方案定稿后的收尾：记录版本、识别仓库、预警冲突，进入闸门 A 并通知。出稿和手动复核共用。"""
        task = self.db.get_task(task_id)
        assert task is not None
        if openspec_flow.enabled(task):
            openspec_flow.read(task, ws)
        if review:
            chat_reply = review["reply"] or chat_reply
            session_id = review["session_id"] or session_id
        review_line = plan_review.summary_line(review)
        reply_text = chat_reply or "已更新方案（docs/plan.md），请审阅技术/业务待确认项。"
        self.db.add_message(
            task_id,
            stage="analyze",
            role="assistant",
            content=f"{reply_text}\n\n{review_line}" if review_line else reply_text,
            session_id=session_id,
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

        # 提取方案预计改动文件与 AI 核实后的目标修改仓库清单（0 AI 额度）
        plan_text_now = ws.read_text(ws.plan_path)
        requirement_sync.record_plan(
            self.db, task_id, prev_plan, plan_text_now, source
        )
        if openspec_flow.enabled(task) or (review and review.get("requirement_updated")):
            # 复核可以产生新版，需求同步和审批必须指向最终生效的同一份方案。
            self.db.add_event(task_id, "REQUIREMENT_SYNC_DONE", "需求解读已与当前方案同步", {
                "synced": requirement_sync.version(plan_text_now), "instructions": "", "diff": ""})
        known_projs = known_project_names(self.config)
        cur_targets = get_task_target_projects(task, known_projs)
        detected_targets = parse_target_projects_from_plan(
            plan_text_now, known_projs, fallback=cur_targets
        )
        if detected_targets:
            def _sync_targets(ex: Dict[str, Any]) -> None:
                ex["target_projects"] = detected_targets

            self.db.mutate_extra_context(task_id, _sync_targets)
            if not self.db.list_task_locked_slots(task_id) and detected_targets[0] != task.get("project"):
                ref_map = (task.get("extra_context") or {}).get("project_ref_paths") or {}
                new_ref_path = ref_map.get(detected_targets[0]) or task.get("repo_path")
                self.db.update_task(
                    task_id, project=detected_targets[0], repo_path=new_ref_path
                )
            if detected_targets != cur_targets:
                self.db.add_event(
                    task_id,
                    "TARGET_PROJECTS_DETECTED",
                    f"方案分析识别本次需修改仓库：{', '.join(detected_targets)}",
                    {"target_projects": detected_targets},
                )
        task = self.db.get_task(task_id) or task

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

        if is_revision and reply_clean:
            # 续聊/修订轮次：直接推送 AI 本轮的增量回答与变更结论，绝不再重复贴 plan.md 开头静态摘要
            title = "方案复核结束" if source == "方案复核" else "方案已更新"
            card_title = f"【{title} · 闸门A】#{task['zentao_id']} {task['title']}"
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
                    "🔧 **技术待核实：**\n"
                    + "\n".join(f"{i + 1}. {q.splitlines()[0][:120]}" for i, q in enumerate(tech_qs[:5]))
                )
            if biz_qs:
                q_parts.append(
                    "📋 **业务问产品：**\n"
                    + "\n".join(f"{i + 1}. {q.splitlines()[0][:120]}" for i, q in enumerate(biz_qs[:5]))
                )
            if q_parts:
                body_text = f"{body_text}\n\n" + "\n\n".join(q_parts)
        if review:
            body_text = f"{body_text}\n\n{plan_review.notice(review)}"

        req_doc_line = (
            f"📖 需求解读+流程图：{self._doc_url(task_id, 'requirement')}\n"
            if ws.requirement_path.exists() and ws.read_text(ws.requirement_path).strip()
            else ""
        )
        actions = (f"OpenSpec 第 {openspec_flow.current(task)['number']} 版，请在控制台核对、改稿和批准。"
                   if openspec_flow.enabled(task) else
                   format_next_actions_menu(TaskStatus.WAIT_PLAN_APPROVAL.value, task['zentao_id']))
        self._notify(
            task_id,
            f"{card_title}\n"
            f"仓库：{format_task_repos_display(task)} | 引擎：{eng_cfg.engine} | {qa_summary}{conflict_line}\n\n"
            f"{body_text}\n\n"
            f"{actions}\n"
            f"{req_doc_line}"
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

    def prepare_mr_product_inquiry(
        self,
        task_id: int,
        *,
        note_ids: Optional[List[int]] = None,
    ) -> Optional[Dict[str, Any]]:
        """为 MR 评审阶段的「需问产品」条目准备产品确认沟通单，优先复用已有产品/测试人与任务专项群。"""
        task = self.db.get_task(task_id)
        if not task:
            return None
        extra = dict(task.get("extra_context") or {})
        watch = dict(extra.get("mr_watch") or {})
        pending = list(watch.get("pending_comments") or [])
        questions = extract_mr_product_questions(pending, note_ids=note_ids)

        prev_inq = self.db.get_latest_inquiry(task_id)
        mr_inq_id = watch.get("product_qa_inquiry_id")
        mr_inq = self.db.get_inquiry(int(mr_inq_id)) if mr_inq_id else None

        # 复用已有人员和专项群；未匹配到产品同事时再查钉钉项目表
        base_people = mr_inq or prev_inq or {}
        people: Dict[str, Any] = {
            "product_source": base_people.get("product_source") or "",
            "product_name": base_people.get("product_name") or "",
            "product_user_id": base_people.get("product_user_id") or "",
            "product_open_id": base_people.get("product_open_id") or "",
            "product_title": base_people.get("product_title") or "",
            "tester_name": base_people.get("tester_name") or "",
            "tester_user_id": base_people.get("tester_user_id") or "",
        }
        if not people["product_user_id"] and self.config.product_qa.enabled:
            resolved = resolve_product_and_tester(self.config, task=task)
            for k, v in resolved.items():
                if v and not people.get(k):
                    people[k] = v

        reused_group_id = str(base_people.get("group_id") or "")
        reused_group_name = str(base_people.get("group_name") or "")
        default_channel = (
            "group"
            if reused_group_id
            else (base_people.get("channel") or ("group" if len(questions) >= 2 else "dm"))
        )
        draft_title, draft_content, auto_group_name = build_mr_product_draft(
            zentao_id=task["zentao_id"],
            title=task.get("title") or "",
            zentao_url=task.get("zentao_url") or "",
            questions=questions,
            channel=default_channel,
        )
        final_group_name = reused_group_name or auto_group_name

        if mr_inq and mr_inq.get("status") == "DRAFT":
            inq = self.db.update_inquiry(
                mr_inq["id"],
                channel=mr_inq.get("channel") or default_channel,
                product_source=people["product_source"],
                product_name=people["product_name"],
                product_user_id=people["product_user_id"],
                product_open_id=people["product_open_id"],
                product_title=people["product_title"],
                tester_name=people["tester_name"],
                tester_user_id=people["tester_user_id"],
                group_id=mr_inq.get("group_id") or reused_group_id,
                group_name=mr_inq.get("group_name") or final_group_name,
                biz_questions=questions,
                draft_title=draft_title,
                draft_content=draft_content,
            )
        else:
            # 继承旧沟通单已看过的消息 ID，避免把闸门 A 阶段群内旧回复当成 MR 评审新回复
            inherited_seen = list((prev_inq or {}).get("seen_msg_ids") or [])
            inq = self.db.create_inquiry(
                task_id=task_id,
                channel=default_channel,
                product_source=people["product_source"],
                product_name=people["product_name"],
                product_user_id=people["product_user_id"],
                product_open_id=people["product_open_id"],
                product_title=people["product_title"],
                tester_name=people["tester_name"],
                tester_user_id=people["tester_user_id"],
                group_name=final_group_name,
                tech_questions=[],
                biz_questions=questions,
                draft_title=draft_title,
                draft_content=draft_content,
                status="DRAFT",
            )
            extra_patch: Dict[str, Any] = {}
            if reused_group_id:
                extra_patch["group_id"] = reused_group_id
            extra_members = list(base_people.get("extra_member_ids") or [])
            if extra_members:
                extra_patch["extra_member_ids"] = extra_members
            if inherited_seen:
                extra_patch["seen_msg_ids"] = inherited_seen
            if extra_patch:
                inq = self.db.update_inquiry(inq["id"], **extra_patch)

        watch["product_qa_inquiry_id"] = inq["id"]
        extra["mr_watch"] = watch
        self.db.update_task(task_id, extra_context=extra)
        return inq

    def _stage_implement(
        self,
        task_id: int,
        *,
        extra_instructions: str = "",
        resume_prompt: Optional[str] = None,
        fresh_session: bool = False,
        skip_branch_prepare: bool = False,
        retry_reason_label: str = "",
        continuation: int = 0,
        retest_target: Optional[str] = None,
        retest_ids: Optional[List[str]] = None,
        mr_retest: Optional[dict] = None,
        comparison: tuple[rework.Snapshot | None, str, str] | None = None,
    ) -> None:
        task = self.db.get_task(task_id)
        assert task is not None
        if openspec_flow.enabled(task):
            openspec_flow.approved(task, self._load_workspace(task))
        prior_status = task["status"]
        if retest_target is not None or not resume_prompt:
            self.db.mutate_extra_context(
                task_id, lambda extra: extra.update(
                    retest_target=(retest_target or "").strip()[:5000], retest_ids=retest_ids or [],
                    mr_retest=mr_retest)
            )
        self.db.update_task(
            task_id,
            status=TaskStatus.IMPLEMENTING.value,
            current_stage="implement",
            error_message="",
        )
        # 在正式进入 4.编码 时原子锁定 1~N 个目标项目的干净槽位并切好分支
        task, bound_repos = self._ensure_bound_repos_for_implement(
            task_id,
            skip_branch_prepare=bool(resume_prompt or skip_branch_prepare),
        )
        ws = self._load_workspace(task)
        if openspec_flow.enabled(task):
            if note := openspec_flow.approved(task, ws, check_head=not (resume_prompt or skip_branch_prepare)):
                self.db.add_event(task_id, "SPEC_BASELINE_OK", note)
        repo_path = Path(task["repo_path"])

        extra = task.get("extra_context") or {}
        retest_target = extra.get("retest_target", "")
        prior_gate = current_selftest(task, ws)
        prior_policy = extra.get("retest") or {}
        cases = extra.get("validation_cases") or []
        if not cases and resume_prompt:
            # 旧任务已经打过卡，优先保留实际编号和标题。
            cases = rework.append_cases([], load_progress(ws.selftest_progress_path))
            cases = cases or rework.plan_cases(ws.read_text(ws.plan_path))
            task["extra_context"] = self.db.mutate_extra_context(task_id, lambda ctx: ctx.update(validation_cases=cases))
        if retest_target and comparison is None:
            before = rework.snapshot(task, self.config.git.ignored_untracked, ws.read_text(ws.plan_path))
            baseline = ""
            last_build = next((run for run in self.db.list_step_runs(task_id) if run["stage"] == "build_test"), {})
            if (prior_gate.get("status") == "pass" and not prior_gate.get("targeted")
                    and last_build.get("status") == "SUCCESS" and ws.read_text(ws.build_test_report_path).strip()
                    and not pending_schema_files(ws) and selftest_proof(task, ws)[0] == "pass"):
                baseline = prior_gate.get("fingerprint", "")
            elif (before and prior_policy.get("scope") not in (None, "full") and not pending_schema_files(ws)
                    and before.fingerprint == prior_policy.get("fingerprint") != prior_gate.get("fingerprint")):
                # 上一轮范围明确但还没自测（多为审查先打回），以上一轮改完的代码为准，结束后合并两轮范围。
                baseline = before.fingerprint
            comparison = before, baseline, prior_status
        # 首次正式编码（非带报错回炉修复）在切好分支后立即并行启动阶段 A 测试数据预造
        if not resume_prompt:
            self._data_prep.start_on_implement(
                task_id, extra_instructions=extra_instructions
            )

        eng_cfg = self.resolve_stage_engine(task, "implement")
        eng_cfg.readonly = False

        # fresh_session=True 时强制开启全新上下文（不传 --resume）
        raw_prev_sid = (
            None
            if fresh_session
            else ((task.get("session_map") or {}).get("implement") if resume_prompt else None)
        )
        prev_sid = self._resolve_reusable_session_id(
            task_id,
            stage="implement",
            target_engine=eng_cfg.engine,
            raw_sid=raw_prev_sid,
        )
        if resume_prompt:
            prompt = resume_prompt
            self._save_pending_implement_retry(
                task_id,
                prompt=resume_prompt,
                fresh_session=fresh_session,
                skip_branch_prepare=skip_branch_prepare,
                reason_label=retry_reason_label,
            )
        else:
            self._clear_pending_implement_retry(task_id)
            prompt = build_implement_prompt(
                config=self.config,
                task=task,
                workspace=ws,
                repo_path=repo_path,
                extra_instructions=extra_instructions,
            )

        def restore_context(original: str) -> str:
            _, diff, _ = self._collect_task_review_bundle(task, max_chars=14000)
            return build_fix_fresh_prompt(
                config=self.config, task=task, workspace=ws, repo_path=repo_path,
                reason_label=retry_reason_label or "编码续聊失效", issue_details=original,
                diff_bundle=diff,
                product_answers=(extra.get("mr_watch") or {}).get("product_answers", ""),
            )

        if resume_prompt and not fresh_session and not prev_sid:
            prompt = restore_context(resume_prompt)
        context = rework_context(task, ws, prompt=prompt) if resume_prompt else rework.case_text(cases)
        if resume_prompt:
            context += (
                "\n历史问题仅作参考，严格按本轮指定范围修复。若可确定受影响的验收编号，"
                "在实施报告 IMPL_STATUS 之前独占一行写 RETEST_CASES: 1.1,2.1（替换为实际编号）。"
                "涉及库存、事务、并发、公共逻辑或影响不清时写 RETEST_CASES: ALL。\n"
            )
        context += IMPLEMENT_RESULT_RULE
        prompt += context
        before_mtime = (
            ws.implement_report_path.stat().st_mtime_ns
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
        if prev_sid and result.exit_code != 0 and is_missing_session_error(
            f"{result.error_summary}\n{result.output_text}"
        ):
            self.db.finish_step_run(
                run_id,
                status="FAILED",
                exit_code=result.exit_code,
                summary="原会话不存在或已失效，已自动清理旧会话 ID 并改用全新会话重跑",
                command=result.command_display,
                session_id="",
                cost_usd=result.cost_usd,
                duration_ms=result.duration_ms,
            )
            self._clear_stage_session(task_id, "implement")
            self.db.add_event(
                task_id,
                "SESSION_RESET_FALLBACK",
                f"[implement] 原会话 {prev_sid[:12]} 不存在或已失效，已自动清理并改用全新会话继续",
            )
            run_id, result = self._execute_ai_step(
                task_id=task_id,
                stage="implement",
                eng_cfg=eng_cfg,
                prompt=restore_context(resume_prompt or prompt) + context,
                repo_path=repo_path,
                task=task,
                workspace=ws,
                resume_session_id=None,
            )
        after_mtime = (
            ws.implement_report_path.stat().st_mtime_ns
            if ws.implement_report_path.exists()
            else 0.0
        )
        if after_mtime <= before_mtime and result.output_text.strip():
            ws.write_text(ws.implement_report_path, result.output_text.strip() + "\n")

        report = ws.read_text(ws.implement_report_path) if after_mtime > before_mtime else result.output_text
        self._assert_ai_stage_ok(
            stage="implement",
            run_id=run_id,
            result=result,
            report_text=report,
            require_non_empty=True,
        )
        if after_mtime > before_mtime:
            ws.touch_report_updated_at(ws.implement_report_path)
        status, reason = implementation_result(report)
        if status != "COMPLETE":
            can_continue = status == "PARTIAL" and continuation < 2
            detail = reason or "实施报告缺少有效的 IMPL_STATUS，请核实后重跑编码"
            if status == "PARTIAL" and not can_continue:
                detail = f"自动补齐 2 轮仍有缺项：{detail}"
            self.db.finish_step_run(
                run_id, status="FAILED", exit_code=result.exit_code,
                summary=f"编码未完成：{detail}", command=result.command_display,
                session_id=result.session_id, cost_usd=result.cost_usd, duration_ms=result.duration_ms,
            )
            if not can_continue:
                raise RuntimeError(f"[implement] 编码未完成：{detail}")
            self.db.add_event(
                task_id, "IMPLEMENT_CONTINUED",
                f"继续补齐已批准的编码缺项（第 {continuation + 1}/2 轮）：{detail}",
            )
            # 沿用原仓库和会话，不重新建分支或重复预造数据。失去会话时仍能核对原始范围。
            next_prompt = (
                f"继续本轮编码，仅补齐已批准但未实现的部分：{detail}\n"
                f"先回读完整方案 {ws.plan_path}、实施报告 {ws.implement_report_path} 和当前 diff，保留已有改动。"
                "保留前轮尚需补造的测试数据类型。禁止提交、推送、执行写 SQL 或新增无关功能。\n"
                f"原始任务约束：\n{resume_prompt or extra_instructions}"
            )
            return self._stage_implement(
                task_id, resume_prompt=next_prompt, skip_branch_prepare=True,
                retry_reason_label=retry_reason_label or "编码缺项补齐", continuation=continuation + 1,
                comparison=comparison,
            )
        proposed = case_revision.proposals(report)
        if proposed:
            original = {c["id"]: c["title"] for c in cases}
            if len({c["id"] for c in proposed}) != len(proposed):
                raise ValueError("同一验收编号有多条修订建议，请合并后重新提交")
            if any(original.get(c["id"]) != c["before"] or c["before"] == c["title"] for c in proposed):
                raise ValueError("编码建议的验收编号或原预期与本轮审批不一致，请核对实施报告")
        self._clear_pending_implement_retry(task_id)

        policy = {}
        if comparison is not None:
            before, baseline, prior_status = comparison
            after = rework.snapshot(task, self.config.git.ignored_untracked, ws.read_text(ws.plan_path))
            policy = rework.retest_scope(
                before, after, baseline="" if pending_schema_files(ws) else baseline, cases=cases, target=retest_target,
                report=report,
            )
            untested = (prior_policy.get("scope") not in (None, "full")
                        and baseline == prior_policy.get("fingerprint") != prior_gate.get("fingerprint"))
            if untested:
                policy = rework.merge_scope(prior_policy, policy)
            manual_ids = extra.get("retest_ids") or []
            if extra.get("mr_retest"):
                policy = rework.apply_mr_retest(policy, extra["mr_retest"], manual_ids)
            elif manual_ids and policy["scope"] not in ("unchanged", "docs"):
                if untested:
                    manual_ids = sorted({*manual_ids, *policy.get("ids", [])})
                policy = dict(policy, scope="manual", ids=manual_ids,
                              reason=f"人工指定复测 {'、'.join(manual_ids)}。系统判断：{policy['reason']}")
            # 升级前的任务没有审查记录，按报告结论判断。
            prior_review = prior_policy.get("review")
            review_ok = prior_review["ok"] if prior_review else not parse_review_verdict(
                ws.read_text(ws.review_report_path)).needs_decision
            if policy["scope"] in rework.REUSE and review_ok:
                policy["review"] = {"fingerprint": policy["fingerprint"], "ok": True}
            policy["keep_draft"] = (policy["scope"] == "unchanged" and review_ok
                                    and prior_status == TaskStatus.WAIT_MR_APPROVAL.value)
        required = extra.get("revision_required") or []
        if required:
            if policy.get("ids"):
                policy["ids"] = sorted(set(policy["ids"]).union(required))
            elif policy.get("scope") in rework.REUSE:
                policy.update(scope="full", ids=[], reason="验收预期已修订，重新验证")
        if policy:
            self.db.add_event(task_id, "RETEST_SCOPE", policy["reason"], policy)
        self.db.mutate_extra_context(task_id, lambda ctx: ctx.update(retest=policy))

        touched_files: List[str] = []
        for b in bound_repos:
            rp_b = Path(b["repo_path"])
            if not rp_b.exists():
                continue
            for rel_f in collect_branch_changed_files(rp_b, self.config.git.ignored_untracked):
                touched_files.append(
                    f"{b['repo_slot']}::{rel_f}" if len(bound_repos) > 1 else rel_f
                )
        self._record_and_check_file_conflicts(
            task_id, files=touched_files, field_key="touched_files", stage_label="编码完成"
        )

        self.db.finish_step_run(
            run_id,
            status="SUCCESS",
            exit_code=0,
            summary="编码发现验收冲突，等待确认" if proposed else "编码实现完成。" + policy.get("reason", "将执行构建单测"),
            command=result.command_display,
            session_id=result.session_id,
            cost_usd=result.cost_usd,
            duration_ms=result.duration_ms,
        )
        self.db.add_event(task_id, "IMPLEMENT_DONE", "编码实现完成。" + (
            "待确认验收变更" if proposed else policy.get("reason", "将执行构建单测")))

        if proposed:
            self._data_prep.cancel(task_id)
            self.db.mutate_extra_context(task_id, lambda ctx: ctx.update(
                pending_case_changes=proposed, selftest_gate=pending_selftest(prior_gate)))
            self.db.update_task(task_id, status=TaskStatus.WAIT_REVIEW_DECISION.value, current_stage="review")
            self.db.add_event(task_id, "CASE_DECISION_REQUIRED", "编码发现验收冲突，等待人工确认", {"changes": proposed})
            self._publish_state(task_id)

    def _wait_queue_free(
        self,
        task_id: int,
        stage: str,
        *,
        status: Optional[Dict[str, Any]],
        busy: Callable[[Dict[str, Any]], bool],
        started: float,
        reason: str,
    ) -> Optional[Dict[str, Any]]:
        """按 build_lock_poll_sec 轮询全局锁，直到 busy 不成立。不消耗 AI 额度，超时或人工中止时抛错。

        返回最后一次状态，查询失败时返回 None，由调用方决定是否继续。
        """
        wait_timeout_sec = max(
            0.0, float(self.config.pipeline.build_lock_wait_timeout_min or 0) * 60.0
        )
        poll_sec = max(1.0, float(self.config.pipeline.build_lock_poll_sec or 20))
        while status is not None and busy(status):
            if self._clock() - started >= wait_timeout_sec:
                raise RuntimeError(
                    f"[{stage}] 等待全局构建锁释放超时（>{int(wait_timeout_sec // 60)} 分钟）：{reason}"
                )
            if self._wait_or_cancelled(task_id, poll_sec):
                raise RuntimeError(f"[{stage}] 已被人工中止，已退出构建锁排队")
            status = query_build_queue_status(self.config)
        return status

    @contextlib.contextmanager
    def _selftest_turn(self, task_id: int, task: Dict[str, Any]):
        """轮到本任务才启动自测 AI，服务停完再让给下一个。

        等其他任务的自测不设上限，它们自己有卡住终止。等外部占用沿用编译的排队上限。
        打印插件不启动 Java 服务，不排队。
        """
        roots = [
            Path(b["repo_path"])
            for b in (get_task_bound_repos(task) or [task])
            if b.get("repo_path") and b.get("project") != print_windows.PROJECT
        ]
        if not roots:
            yield
            return
        pipeline = self.config.pipeline
        poll_sec = max(1.0, float(pipeline.build_lock_poll_sec or 20))
        announced = False

        def announce(holder: str) -> None:
            nonlocal announced
            if announced:
                return
            announced = True
            msg = f"{holder}正占用本机服务，自测排队中，释放后自动开始（等待不消耗 AI 额度，可随时停止）"
            self.db.add_event(task_id, "SELFTEST_WAITING_LOCK", msg)
            self._notify(
                task_id,
                f"【自测排队中】#{task['zentao_id']} {task['title']}\n{msg}\n控制台：{self._task_url(task_id)}",
            )

        while not self._selftest_slot.acquire(blocking=False):
            announce(self._selftest_slot_owner or "其他任务的自测")
            if self._wait_or_cancelled(task_id, poll_sec):
                raise RuntimeError("[selftest] 已被人工中止，已退出自测排队")
        try:
            self._selftest_slot_owner = f"#{task['zentao_id']} 的自测"
            status = query_build_queue_status(self.config)
            if status and (holder := foreign_queue_holder(status, roots)):
                reason = f"本机服务被 {holder} 占用，自测还没开始。请先处理占用方再重跑自测"
                if not pipeline.build_lock_wait_timeout_min:
                    raise RuntimeError(f"[selftest] {reason}")
                announce(holder)
                self._wait_queue_free(
                    task_id,
                    "selftest",
                    status=status,
                    busy=lambda s: bool(foreign_queue_holder(s, roots)),
                    started=self._clock(),
                    reason=reason,
                )
            if announced:
                self.db.add_event(task_id, "SELFTEST_LOCK_RELEASED", "本机服务已空闲，开始自测")
            yield
        finally:
            self._selftest_slot_owner = ""
            self._selftest_slot.release()

    def _stage_build_test_with_autofix(self, task_id: int) -> None:
        """确定性 BUILD_TEST 硬门禁：撞全局 RUN 锁时支持自动排队等锁释放；编译/单测失败时自动续聊修复（最多 N 轮）。"""
        max_fixes = max(0, int(self.config.pipeline.build_test_auto_fix_max_rounds))
        wait_timeout_sec = max(
            0.0, float(self.config.pipeline.build_lock_wait_timeout_min or 0) * 60.0
        )
        poll_sec = max(1.0, float(self.config.pipeline.build_lock_poll_sec or 20))

        for round_idx in range(0, max_fixes + 1):
            lock_wait_started: Optional[float] = None
            lock_wait_notified = False
            empty_retry_budget = 1

            while True:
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

                # 单仓直跑时避免在工作台误报占用构建锁，多仓的执行方式按各仓配置决定。
                project_cfg = self.config.projects.get(task["project"])
                engine = "build-queue.sh"
                if len(get_task_bound_repos(task)) > 1:
                    engine = "multi-repo"
                elif project_cfg and not project_cfg.use_build_queue:
                    engine = "direct"
                run_id = self.db.create_step_run(
                    task_id=task_id, stage="build_test", engine=engine
                )
                log_dir = Path(self.config.paths.log_dir)
                log_file = log_dir / f"task-{task_id}-build_test-{run_id}.log"
                trace_file = log_dir / f"task-{task_id}-build_test-{run_id}.events.jsonl"
                self.db.update_step_run(
                    run_id,
                    log_path=str(log_file),
                    trace_path=str(trace_file),
                    summary="正在按项目配置执行编译与单测...",
                )
                tw = TraceWriter(
                    task_id=task_id,
                    run_id=run_id,
                    stage="build_test",
                    trace_path=trace_file,
                    bus=self.bus,
                )

                try:
                    gate_res = self._run_multi_or_single_build_gate(
                        task, log_file, tw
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

                if gate_res.resource_blocked:
                    self.db.add_event(
                        task_id,
                        "BUILD_TEST_RESOURCE_BLOCKED",
                        gate_res.summary,
                        {
                            "holder_task_id": gate_res.holder_task_id,
                            "holder_services": gate_res.holder_services,
                        },
                    )
                    q_status = query_build_queue_status(self.config)
                    if wait_timeout_sec <= 0 or q_status is None:
                        raise RuntimeError(f"[build_test] {gate_res.summary}")

                    if lock_wait_started is None:
                        lock_wait_started = self._clock()
                    if not lock_wait_notified:
                        lock_wait_notified = True
                        wait_min_disp = int(self.config.pipeline.build_lock_wait_timeout_min)
                        wait_msg = (
                            f"全局 RUN 锁正被任务 #{gate_res.holder_task_id or '?'} "
                            f"({gate_res.holder_services or '本地服务'}) 占用，自动排队等待锁释放后开编"
                            f"（每 {int(poll_sec)}s 0 额度探测，最长等 {wait_min_disp} 分钟，可随时点停止中止）"
                        )
                        self.db.add_event(task_id, "BUILD_TEST_WAITING_LOCK", wait_msg)
                        self._notify(
                            task_id,
                            f"【构建锁排队等待中】#{task['zentao_id']} {task['title']}\n"
                            f"{wait_msg}\n控制台：{self._task_url(task_id)}",
                        )

                    waited_on_run = str(q_status.get("mode") or "") == "run"
                    q_status = self._wait_queue_free(
                        task_id,
                        "build_test",
                        status=q_status,
                        busy=lambda s: str(s.get("mode") or "") == "run",
                        started=lock_wait_started,
                        reason=gate_res.summary,
                    )
                    if q_status is None:
                        raise RuntimeError(f"[build_test] {gate_res.summary}")

                    if not waited_on_run:
                        if empty_retry_budget <= 0:
                            raise RuntimeError(f"[build_test] {gate_res.summary}")
                        empty_retry_budget -= 1
                    self.db.add_event(
                        task_id,
                        "BUILD_TEST_LOCK_RELEASED",
                        "检测到全局 RUN 锁已释放，自动开始执行编译与单测",
                    )
                    continue

                break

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
                    _, diff_bundle, _ = self._collect_task_review_bundle(
                        task, max_chars=12000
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
                    retry_reason_label=f"构建/单测失败修复（第 {round_idx + 1} 轮）",
                )
                if self.db.get_task(task_id)["extra_context"].get("pending_case_changes"):
                    return
                self._data_prep.trigger_after_implement_or_on_build(
                    task_id, from_standalone_build=False
                )
                continue

            raise RuntimeError(
                f"[build_test] {gate_res.summary}（已自动修复 {max_fixes} 轮仍未通过，请查看 build-test-report.md 或点击终端接管）"
            )

    def _start_selftest_progress_watcher(
        self,
        task_id: int,
        task: Dict[str, Any],
        ws: TaskWorkspace,
        *,
        preserve_existing: bool = False,
    ) -> SelftestProgressWatcher:
        """自动自测期间监控打卡文件：变化推看板摘要；失败/排查/超时未打卡发控制群。"""
        path = ws.selftest_progress_path
        if path.exists() and not preserve_existing:
            # 全新自测时旧进度另存，避免旧的失败状态被误报；续测时保留已有 pass 项
            path.replace(path.with_name("selftest-progress.prev.json"))
        if not preserve_existing and rework.selected_cases(task):
            init_progress(path, rework.selected_cases(task))
        head = f"#{task.get('zentao_id', '')} {task.get('title', '')}".strip()
        task_url = self._task_url(task_id)

        def _on_change(line: str, summary: Dict[str, Any]) -> None:
            self.bus.publish(
                task_id,
                "selftest_progress",
                {"stage": "selftest", "summary": line, "progress": summary},
            )

        def _on_alert(kind: str, payload: Dict[str, Any]) -> None:
            s = payload.get("summary") or {}
            prog = f"进度 {s.get('done', 0)}/{s.get('total', 0)}"
            if kind == "item":
                it = payload.get("item") or {}
                st = it.get("status", "")
                label = "失败" if st == "fail" else "排查中"
                title = f"【自测{label}】{head}"
                text = (
                    f"{title}\n检查点 {it.get('id', '')}「{it.get('title', '')}」{label}"
                    + (f"：{it.get('note')}" if it.get("note") else "")
                    + f"\n{prog}\n控制台：{task_url}"
                )
                event_type = "SELFTEST_PROGRESS_ALERT"
            else:
                cur = s.get("current") or {}
                title = f"【自测可能卡住】{head}"
                if payload.get("never_started"):
                    last = "自测启动后尚未打卡"
                else:
                    last = (
                        f"最后打卡：{cur.get('id', '')} "
                        f"{STATUS_LABELS.get(cur.get('status', ''), cur.get('status', ''))}"
                        f"「{cur.get('title', '')}」"
                        + (f"（{cur.get('note')}）" if cur.get("note") else "")
                    )
                text = (
                    f"{title}\n已 {payload.get('idle_min', 0)} 分钟未打卡，{last}\n"
                    f"{prog}\n控制台：{task_url}"
                )
                event_type = "SELFTEST_PROGRESS_STALL"
            try:
                ok, msg, _ = self.notifier.send_to_control_group(text, title=title[:48])
            except Exception as exc:  # 通知失败不影响自测
                ok, msg = False, f"控制群发送异常: {exc}"
            self.db.add_event(task_id, event_type, msg, {"preview": text[:200], "sent": ok})

        watcher = SelftestProgressWatcher(
            path,
            stall_alert_min=self.config.pipeline.selftest_stall_alert_min,
            on_change=_on_change,
            on_alert=_on_alert,
            seed_existing=preserve_existing,
        )
        watcher.start()
        return watcher

    def _build_selftest_timeout_policy(
        self, task_id: int, task: Dict[str, Any], ws: TaskWorkspace
    ) -> Optional[SelftestTimeoutPolicy]:
        idle_min = self.config.pipeline.selftest_idle_timeout_min
        if not idle_min or idle_min <= 0:
            return None
        head = f"#{task.get('zentao_id', '')} {task.get('title', '')}".strip()
        task_url = self._task_url(task_id)

        def _on_long_run(elapsed_min: int, summary: Dict[str, Any]) -> None:
            prog = f"进度 {summary.get('done', 0)}/{summary.get('total', 0)}"
            cur = summary.get("current") or {}
            cur_line = (
                f"当前：{cur.get('id', '')}「{cur.get('title', '')}」"
                if cur.get("id")
                else "当前：正在推进"
            )
            title = f"【自测长耗时提醒】{head}"
            text = (
                f"{title}\n自测已持续运行 {elapsed_min} 分钟（仍有打卡进展，未中断）\n"
                f"{prog} · {cur_line}\n控制台：{task_url}"
            )
            try:
                ok, msg, _ = self.notifier.send_to_control_group(text, title=title[:48])
            except Exception as exc:
                ok, msg = False, f"控制群发送异常: {exc}"
            self.db.add_event(
                task_id,
                "SELFTEST_LONG_RUN_ALERT",
                msg,
                {"preview": text[:200], "elapsed_min": elapsed_min, "sent": ok},
            )

        return SelftestTimeoutPolicy(
            ws.selftest_progress_path,
            idle_kill_min=idle_min,
            long_run_alert_min=self.config.pipeline.selftest_long_run_alert_min,
            report_path=ws.selftest_report_path,
            on_long_run=_on_long_run,
        )

    def _stage_selftest(
        self, task_id: int, *, feedback: str = "", resume: bool = False
    ) -> bool:
        """按 selftest_mode 分流。返回 True 表示任务暂停等待人工自测确认。"""
        task = self.db.get_task(task_id)
        assert task is not None
        mode = (task.get("selftest_mode") or SelftestMode.AUTO_LOCAL.value).lower()
        ws = self._load_workspace(task)

        prior = current_selftest(task, ws)
        if mode == SelftestMode.UNIT_ONLY.value:
            if unresolved_selftest(prior) or task["extra_context"].get("revision_required"):
                raise RuntimeError("[selftest] 上次有业务场景失败，不能用仅单测代替复测")
            self.db.mutate_extra_context(task_id, lambda ctx: ctx.update(
                selftest_gate={"status": "pass", "detail": "仅单测模式，未执行本地业务自测"}
            ))
            ws.write_text(
                ws.selftest_report_path,
                f"# 自测报告（#{task['zentao_id']}）\n\n"
                "- 自测模式：`unit_only`（仅编译与聚焦单测）\n"
                "- 结果：已由 `BUILD_TEST` 确定性硬门禁验证通过（详见 `build-test-report.md`），按配置跳过本地起服务联调。\n",
            )
            self.db.add_event(
                task_id, "SELFTEST_SKIPPED_UNIT_ONLY", "模式为 unit_only，跳过起服务联调"
            )
            return False

        # auto_local 与 manual_local 进入自测前与后台测试数据准备协线程限时汇合（超时软降级不阻断）
        self._data_prep.join_before_selftest(task_id)
        extra = task.get("extra_context") or {}
        schema_files = pending_schema_files(ws)
        schema_hint = ""
        if schema_files:
            confirmation = "审批时已确认" if extra.get("test_schema_ready") else "审批时未确认"
            schema_hint = (
                f"测试库表结构（{confirmation}）：{', '.join(schema_files)}。"
                "先只读核对 sql/pending 中变更涉及的表、字段和索引，不执行变更。"
                "缺失或无法核对时立即记录阻塞，暂停业务验证。\n"
            )
            self.db.add_event(task_id, "SELFTEST_SCHEMA_CHECK", schema_hint)

        if mode == SelftestMode.MANUAL_LOCAL.value:
            manual_status = "blocked" if unresolved_selftest(prior) else "manual_pending"
            self.db.mutate_extra_context(task_id, lambda ctx: ctx.update(
                selftest_gate={"status": manual_status, "detail": "等待人工确认自测", "failed_ids": prior.get("failed_ids", [])}
            ))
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
            data_link_line = (
                f"测试数据清单：{self._doc_url(task_id, 'selftest_data')}\n"
                if ws.valid_selftest_data().strip()
                else ""
            )
            self._notify(
                task_id,
                f"【待人工本地自测】#{task['zentao_id']} {task['title']}\n"
                f"编译与单测硬门禁已通过，请在本地验证后操作：\n"
                f"{schema_hint}"
                f"{data_link_line}"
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
        self._publish_state(task_id)
        with self._selftest_turn(task_id, task):
            return self._run_auto_selftest(
                task_id, task, ws, prior=prior, schema_files=schema_files, schema_hint=schema_hint,
                feedback=feedback, resume=resume,
            )

    def _run_auto_selftest(
        self,
        task_id: int,
        task: Dict[str, Any],
        ws: TaskWorkspace,
        *,
        prior: Dict[str, Any],
        schema_files: List[str],
        schema_hint: str,
        feedback: str,
        resume: bool,
    ) -> bool:
        """已轮到本任务使用本机服务，启动 AI 自测并按打卡判定结果。"""
        repo_path = Path(task["repo_path"])
        eng_cfg = self.resolve_stage_engine(task, "selftest")
        eng_cfg.readonly = False

        extra = task.get("extra_context") or {}
        policy = extra.get("retest") or {}
        start = rework.snapshot(task, self.config.git.ignored_untracked, ws.read_text(ws.plan_path))
        fingerprint = start.fingerprint if start else ""
        # 人工指定范围时表结构仍会先只读核对，不因存在 DDL 扩大为完整回归。
        if policy.get("ids") and ((schema_files and policy.get("scope") != "manual") or not fingerprint or fingerprint != policy.get("fingerprint")
                                  or not set(prior.get("failed_ids", [])) <= set(policy["ids"])):
            policy = dict(policy, scope="full", ids=[], reason="构建后代码变化或无法核实，完整回归")
            extra["retest"] = policy
        revisions = extra.get("revision_required") or []
        if revisions and policy.get("ids"):
            policy["ids"] = sorted(set(policy["ids"]).union(revisions))
        if prior.get("fingerprint") and fingerprint != prior["fingerprint"]:
            resume = False
        pending = {"status": "blocked", "detail": "本轮自动自测尚未完成", "fingerprint": fingerprint,
                   "failed_ids": prior.get("failed_ids", [])}
        self.db.mutate_extra_context(task_id, lambda ctx: ctx.update(selftest_gate=pending, retest=policy))
        required = rework.selected_cases(task)
        raw_prev_sid = (task.get("session_map") or {}).get("selftest") if resume else None
        prev_sid = self._resolve_reusable_session_id(
            task_id,
            stage="selftest",
            target_engine=eng_cfg.engine,
            raw_sid=raw_prev_sid,
        )
        resumed_prog = (
            prepare_resume_progress(ws.selftest_progress_path, implementation=ws.implement_report_path,
                                    required=required, reopen=[*(prior.get("key_skipped") or []), *revisions])
            if resume else None
        )
        if resumed_prog:
            prog_sum = summarize_selftest_progress(resumed_prog)
            done_cnt = prog_sum.get("done", 0)
            total_cnt = prog_sum.get("total", 0)
            rem_cnt = max(0, total_cnt - done_cnt)
            self.db.add_event(
                task_id,
                "SELFTEST_RESUME_PROGRESS",
                f"断点续测：保留已完成的 {done_cnt}/{total_cnt} 个检查点，本轮仅补测剩余 {rem_cnt} 项"
                + ("（续聊原会话）" if prev_sid else "（新会话沿用进度）"),
            )
            prompt = build_selftest_resume_prompt(
                config=self.config,
                task=task,
                workspace=ws,
                repo_path=repo_path,
                progress_data=resumed_prog,
                feedback=feedback,
                is_same_session=bool(prev_sid),
            )
            preserve_existing = True
        else:
            if not feedback.strip():
                # 无已有进度且无补充指令时按全新自测开跑，避免原会话残留旧 init 上下文干扰
                prev_sid = None
            prompt = build_selftest_prompt(
                config=self.config,
                task=task,
                workspace=ws,
                repo_path=repo_path,
                feedback=feedback,
            )
            preserve_existing = False

        prompt += build_retest_context(task, resume=preserve_existing)
        if eng_cfg.engine != "mock":
            for bound in get_task_bound_repos(task) or [task]:
                if bound.get("project") == print_windows.PROJECT:
                    prompt += print_windows.selftest_context(
                        self.config.projects.get(print_windows.PROJECT), Path(bound["repo_path"]), ws.evidence_dir,
                    )
                    break
        if schema_hint:
            prompt += (
                f"\n## 业务自测前必做\n{schema_hint}"
                "先打卡 0.ddl（测试库结构核对）并记录只读证据，核实后才标 pass。"
                "若被阻塞，打卡 fail、写报告后立即停止，不启动服务或造数。\n"
            )

        before_mtime = (
            ws.selftest_report_path.stat().st_mtime_ns
            if ws.selftest_report_path.exists()
            else 0.0
        )
        watcher = self._start_selftest_progress_watcher(
            task_id, task, ws, preserve_existing=preserve_existing
        )
        timeout_policy = self._build_selftest_timeout_policy(task_id, task, ws)
        try:
            run_id, result = self._execute_ai_step(
                task_id=task_id,
                stage="selftest",
                eng_cfg=eng_cfg,
                prompt=prompt,
                repo_path=repo_path,
                task=task,
                workspace=ws,
                resume_session_id=prev_sid,
                timeout_policy=timeout_policy,
            )
        finally:
            watcher.stop()
            # 引擎可能在写出失败打卡后超时。续测不能靠跳过该项消除已经复现的失败。
            progress = load_progress(ws.selftest_progress_path)
            observed = {i["id"] for i in business_items(progress) if i.get("status") == "fail"}
            if observed:
                pending["failed_ids"] = sorted(observed.union(pending["failed_ids"]))
                self.db.mutate_extra_context(task_id, lambda ctx: ctx.update(
                    selftest_gate=pending,
                    validation_cases=rework.append_cases(extra.get("validation_cases") or [], progress),
                ))
            stop_failures: List[str] = []
            try:
                stopped_svcs: List[str] = []
                bound_for_stop = get_task_bound_repos(task)
                stop_targets = (
                    [(b["project"], Path(b["repo_path"])) for b in bound_for_stop if b.get("repo_path")]
                    if bound_for_stop
                    else [(str(task.get("project") or ""), repo_path)]
                )
                for proj_k, rp_stop in stop_targets:
                    sub_t = {**task, "project": proj_k, "repo_path": str(rp_stop)}
                    for svc in stop_task_local_services(
                        self.config, task=sub_t, repo_path=rp_stop, failures=stop_failures
                    ):
                        if svc not in stopped_svcs:
                            stopped_svcs.append(svc)
                if stopped_svcs:
                    self.db.add_event(
                        task_id,
                        "SELFTEST_SERVICES_STOPPED",
                        f"离开自测阶段，已自动停止本槽位受管本地服务并释放 RUN 租约：{', '.join(stopped_svcs)}",
                    )
            except Exception as stop_exc:
                stop_failures.append(str(stop_exc)[:200])
            if stop_failures:
                stop_warn = f"自测结束后本地服务没有停掉，后续编译会被挡住，请手动停止：{'；'.join(stop_failures)[:500]}"
                self.db.add_event(task_id, "SELFTEST_SERVICES_STOP_WARN", stop_warn)
                self._notify(
                    task_id,
                    f"【本地服务未停止】#{task['zentao_id']} {task['title']}\n{stop_warn}\n控制台：{self._task_url(task_id)}",
                )
        after_mtime = (
            ws.selftest_report_path.stat().st_mtime_ns
            if ws.selftest_report_path.exists()
            else 0.0
        )
        if after_mtime <= before_mtime and result.output_text.strip():
            ws.write_text(ws.selftest_report_path, result.output_text.strip() + "\n")

        report_text = ws.read_text(ws.selftest_report_path) if after_mtime > before_mtime else result.output_text
        self._assert_ai_stage_ok(
            stage="selftest",
            run_id=run_id,
            result=result,
            report_text=report_text,
            require_non_empty=True,
            allow_denials=True,
        )
        if after_mtime > before_mtime:
            ws.touch_report_updated_at(ws.selftest_report_path)
            report_text = ws.read_text(ws.selftest_report_path)

        gate = assess_selftest(progress, report_text, required, sorted(set(pending["failed_ids"]).union(revisions)),
                               require_schema=bool(schema_files), accepted_skips=extra.get("accepted_skips"))
        gate = note_denials(gate, result.permission_denials)
        gate.update(fingerprint=fingerprint, targeted=bool(policy.get("ids")))
        cases = rework.append_cases(extra.get("validation_cases") or [], progress)
        self.db.mutate_extra_context(task_id, lambda ctx: ctx.update(
            selftest_gate=gate, validation_cases=cases,
            revision_required=[k for k in revisions if k in gate["failed_ids"] or gate["status"] == "blocked"]))
        self.db.finish_step_run(
            run_id,
            status={"pass": "SUCCESS", "warn": "WARN"}.get(gate["status"], "FAILED"),
            exit_code=0,
            summary=gate["detail"],
            command=result.command_display,
            session_id=result.session_id,
            cost_usd=result.cost_usd,
            duration_ms=result.duration_ms,
            denials=result.permission_denials,
        )
        if gate["status"] == "blocked":
            raise RuntimeError(f"[selftest] {gate['detail']}")
        self.db.add_event(task_id, "SELFTEST_DONE", gate["detail"], gate)
        return False

    def _stage_review(self, task_id: int) -> bool:
        """只读审查当前代码。返回 True 表示停下等人决策。自测已有结论时（如自测期间代码变了）一并汇总。"""
        task = self.db.get_task(task_id)
        assert task is not None
        gate = current_selftest(task, self._load_workspace(task))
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

        status_summary, diff_bundle, branch_changed = self._collect_task_review_bundle(
            task, max_chars=REVIEW_DIFF_MAX_CHARS
        )
        mr_fixing_files = [
            str(c.get("file_path") or "")
            for c in (((task.get("extra_context") or {}).get("mr_watch") or {}).get("handled_comments") or [])
            if isinstance(c, dict) and c.get("resolution_status") == "fixing" and c.get("file_path")
        ]
        scope_ref_text = ws.read_text(ws.plan_path) + (
            "\n" + "\n".join(mr_fixing_files) if mr_fixing_files else ""
        )
        drift_info = check_scope_drift(scope_ref_text, branch_changed)
        out_of_scope_files = drift_info.get("out_of_scope_files") or []
        if out_of_scope_files:
            self.db.add_event(
                task_id,
                "SCOPE_DRIFT_PRECHECK",
                f"范围预检发现 {len(out_of_scope_files)} 个方案未提及的非测试改动文件：{', '.join(out_of_scope_files[:5])}",
                {"out_of_scope_files": out_of_scope_files},
            )
        def review_prompt(diff: str) -> str:
            return build_review_prompt(
                config=self.config,
                task=task,
                workspace=ws,
                repo_path=repo_path,
                status_summary=status_summary,
                diff_bundle=diff,
                out_of_scope_files=out_of_scope_files,
            )

        prompt = review_prompt(diff_bundle)
        overflow = len(prompt.encode()) - PROMPT_ARG_MAX_BYTES
        if overflow > 0:
            # claude 和 agy 通过命令行参数接收提示词，超出单参数上限会直接启动失败。
            _, diff_bundle, _ = self._collect_task_review_bundle(
                task, max_chars=max(8000, len(diff_bundle) - overflow)
            )
            prompt = review_prompt(diff_bundle)

        before_dirty = snapshot_dirty_fingerprint(
            repo_path, self.config.git.ignored_untracked
        )
        before_mtime = (
            ws.review_report_path.stat().st_mtime_ns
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
            ws.review_report_path.stat().st_mtime_ns
            if ws.review_report_path.exists()
            else 0.0
        )
        if after_mtime <= before_mtime and result.output_text.strip():
            ws.write_text(ws.review_report_path, result.output_text.strip() + "\n")

        review_md = ws.read_text(ws.review_report_path) if after_mtime > before_mtime else result.output_text
        self._assert_ai_stage_ok(
            stage="review",
            run_id=run_id,
            result=result,
            report_text=review_md,
            require_non_empty=False,
        )
        if not review_md.strip():
            review_md = "本轮审查未返回报告，请重跑审查或人工核对。"
            ws.write_text(ws.review_report_path, review_md)
        elif after_mtime > before_mtime:
            ws.touch_report_updated_at(ws.review_report_path)
            review_md = ws.read_text(ws.review_report_path)

        after_dirty = snapshot_dirty_fingerprint(
            repo_path, self.config.git.ignored_untracked
        )
        if after_dirty != before_dirty:
            self.db.add_event(
                task_id,
                "READONLY_WARN",
                "检测到只读审查阶段工作区文件列表发生变化，请核实",
            )

        verdict = parse_review_verdict(review_md, require_issues=True)
        reviewed = {"fingerprint": self._code_fingerprint(task, ws), "ok": not verdict.needs_decision}
        self.db.mutate_extra_context(
            task_id, lambda ctx: ctx.setdefault("retest", {}).update(review=reviewed)
        )
        self._merge_selftest(verdict, gate)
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
            self._wait_review_decision(task_id, ws, verdict, gate)
            return True
        return False

    @staticmethod
    def _merge_selftest(verdict: Any, gate: Dict[str, Any]) -> None:
        """把本轮自测的失败和关键场景跳过并入审查结论，一次交给人工决定。"""
        if gate.get("status") == "fail":
            verdict.verdict = "NEEDS_FIX"
            verdict.needs_decision = True
            verdict.issues.insert(0, "[自测失败] " + gate["detail"])
            verdict.summary = f"自测未通过，待统一处理。{gate['detail']}。代码审查意见：{verdict.summary}"
        elif gate.get("status") == "warn" and (key_skipped := gate.get("key_skipped")):
            verdict.needs_decision = True
            verdict.issues.insert(0, "[关键场景未验证] " + gate["detail"])
            verdict.summary = f"关键场景 {'、'.join(key_skipped)} 未验证，待你决定补测或接受。代码审查意见：{verdict.summary}"

    def _wait_review_decision(
        self, task_id: int, ws: TaskWorkspace, verdict: Any, gate: Dict[str, Any]
    ) -> None:
        """停在审查决策，附上审查意见和本轮自测进展。"""
        task = self.db.get_task(task_id)
        self.db.update_task(
            task_id,
            status=TaskStatus.WAIT_REVIEW_DECISION.value,
            current_stage="review",
            error_message="",
        )
        self._publish_state(task_id)
        if verdict.issues:
            issues_block = "\n".join(f"- {item}" for item in verdict.issues[:10])
            if len(verdict.issues) > 10:
                issues_block += f"\n- ... 共 {len(verdict.issues)} 项（详见完整审查报告）"
            body_preview = f"**本次分析出的具体问题清单：**\n{issues_block}"
        else:
            review_md = ws.read_text(ws.review_report_path).strip()
            body_preview = review_md[:700]
            if len(review_md) > 700:
                body_preview += "\n...(回复「看审查」由机器人分段发全文，或点下方阅读页)"
        tested = gate.get("status") in ("pass", "warn", "fail")
        if gate.get("status") == "fail":
            actions = "请按审查意见一并修复，或回到自测补测。业务自测失败不能忽略。"
        else:
            hint = ""
            if not tested:
                hint = "自测还没开始，选「忽略阻断」会先自测，通过后再起草 MR。\n"
            elif gate.get("key_skipped"):
                hint = "关键场景未验证，可在控制台回到自测补测，忽略即表示接受未验证。\n"
            actions = hint + format_next_actions_menu(
                TaskStatus.WAIT_REVIEW_DECISION.value, task["zentao_id"])
        self._notify(
            task_id,
            f"【{'自测与审查' if tested else '审查'}待决策】#{task['zentao_id']} {task['title']}\n"
            f"{verdict.summary}\n\n"
            f"{body_preview}\n\n"
            f"{actions}\n"
            f"📄 完整审查阅读页：{self._doc_url(task_id, 'review')}\n"
            f"控制台：{self._task_url(task_id)}",
        )
        self._send_doc_to_control_group(
            ws.review_report_path, f"{task['zentao_id']}-code-review.md"
        )

    def _stage_draft_mr(self, task_id: int) -> None:
        task = self.db.get_task(task_id)
        assert task is not None
        if blocker := selftest_blocker(task):
            raise RuntimeError(blocker)
        self.db.update_task(
            task_id,
            status=TaskStatus.DRAFTING_MR.value,
            current_stage="draft_mr",
            error_message="",
        )
        ws = self._load_workspace(task)
        repo_path = Path(task["repo_path"])
        bound_repos = get_task_bound_repos(task)
        ws_targets = (
            bound_repos
            if bound_repos
            else [
                {
                    "project": str(task.get("project") or ""),
                    "repo_slot": str(task.get("repo_slot") or ""),
                    "repo_path": str(repo_path),
                }
            ]
        )
        ws_rc = 0
        ws_err_parts: List[str] = []
        ws_fixed_all: List[str] = []
        dry_run_parts: List[str] = []
        for b in ws_targets:
            rp_b = Path(b["repo_path"])
            if not rp_b.exists():
                continue
            rel_files = [
                f["path"]
                for f in list_changed_relative_paths(
                    rp_b, self.config.git.ignored_untracked
                )
            ]
            rc_b, err_b, fixed_b = check_worktree_whitespace(
                rp_b, rel_files, auto_fix=True
            )
            if rc_b != 0 and err_b:
                ws_rc = rc_b
                ws_err_parts.append(
                    f"[{b['project']}] {err_b}" if len(ws_targets) > 1 else err_b
                )
            for fx in fixed_b:
                ws_fixed_all.append(
                    f"{b['repo_slot']}::{fx}" if len(ws_targets) > 1 else fx
                )
            if rel_files or len(ws_targets) == 1:
                _, dr_b = run_mr_dry_run(self.config, repo_path=rp_b)
                dry_run_parts.append(
                    f"=== [{b['project']} / {b['repo_slot']}] ===\n{dr_b}"
                    if len(ws_targets) > 1
                    else dr_b
                )

        if ws_fixed_all:
            self.db.add_event(
                task_id,
                "WHITESPACE_AUTOFIXED",
                f"进闸门 B 前自动清理了 {len(ws_fixed_all)} 个改动文件的新增行尾空白/末尾多余空行：{', '.join(ws_fixed_all[:5])}",
                {"files": ws_fixed_all},
            )
        # 本地临时测试只在页面展示，不进草稿和建议提交清单
        changed_files = [
            f for f in collect_task_changed_files(task, self.config.git.ignored_untracked)
            if not f.get("lock_reason")
        ]
        ws_err = "\n".join(ws_err_parts).strip()
        dry_run_out = "\n\n".join(dry_run_parts).strip()
        if ws_rc != 0 and ws_err:
            dry_run_out = (dry_run_out + f"\n\n[WARNING] git diff --check 未通过:\n{ws_err}").strip()

        eng_cfg = self.resolve_stage_engine(task, "draft_mr")
        eng_cfg.readonly = True
        mw_draft = dict((task.get("extra_context") or {}).get("mr_watch") or {})
        fixing_for_draft = [
            c
            for c in (mw_draft.get("handled_comments") or [])
            if c.get("resolution_status") == "fixing"
        ]
        prompt = build_draft_mr_prompt(
            config=self.config,
            task=task,
            workspace=ws,
            repo_path=repo_path,
            changed_files=changed_files,
            dry_run_output=dry_run_out,
            fixing_comments=fixing_for_draft,
            product_answers=str(mw_draft.get("product_answers") or ""),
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
            "whitespace_check_error": ws_err if ws_rc != 0 else "",
        }
        if parsed:
            for k in ("commit_message", "mr_title", "mr_description", "zentao_note"):
                if parsed.get(k):
                    update_payload[k] = str(parsed[k]).strip()
            raw_replies = parsed.get("mr_comment_replies")
            if isinstance(raw_replies, dict):
                clean_replies = {
                    str(nid): str(txt).strip()
                    for nid, txt in raw_replies.items()
                    if str(txt or "").strip()
                }
                if clean_replies:
                    update_payload["mr_comment_replies"] = clean_replies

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
        touched_for_mr = [f["path"] for f in changed_files]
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
            f"仓库：{format_task_repos_display(task)} | 分支：{task['branch_name']} | 变更文件：共 {len(sug_files)} 个{conflict_tail}\n\n"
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

    def _clean_local_tests(self, task: Dict[str, Any], ws: TaskWorkspace, files: List[str]) -> List[str]:
        """提交前清理本次交付仓库里的本地临时测试，备份留在任务目录。返回清理掉的 slot::路径。"""
        changed = collect_task_changed_files(task, self.config.git.ignored_untracked)
        slots = {f["repo_slot"] for f in changed if f["path"] in files}
        by_repo: Dict[str, List[str]] = {}
        for f in changed:
            if f.get("lock_reason") and f["repo_slot"] in slots:
                by_repo.setdefault(f["repo_slot"], []).append(f["rel_path"])
        paths = {b["repo_slot"]: b["repo_path"] for b in get_task_bound_repos(task)}
        root = ws.dir / "local-tests" / time.strftime("%Y%m%d-%H%M%S")
        for slot, rels in by_repo.items():
            try:
                clean_local_tests(paths[slot], rels, root / slot)
            except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
                raise DeliverError(f"清理本地临时测试失败，尚未提交：{exc}") from exc
            self.db.add_event(
                task["id"], "LOCAL_TESTS_CLEANED",
                f"交付前已从 {slot} 清理 {len(rels)} 个本地临时测试，备份在 {root / slot}",
                {"files": rels},
            )
        return [f"{slot}::{rel}" for slot, rels in by_repo.items() for rel in rels]

    def _keep_verified_version(
        self, task_id: int, ws: TaskWorkspace, before: Optional[rework.Snapshot], cleaned: List[str]
    ) -> None:
        """提交后 HEAD 变了，内容与自测过的一致时改记提交后的标识，否则下次返工只能完整回归。"""
        task = self.db.get_task(task_id)
        gate = (task.get("extra_context") or {}).get("selftest_gate") or {}
        if not before or gate.get("status") != "pass" or gate.get("fingerprint") != before.fingerprint:
            return
        after = rework.snapshot(task, self.config.git.ignored_untracked, ws.read_text(ws.plan_path))
        if rework.delivered_as_tested(before, after, cleaned):
            self.db.mutate_extra_context(
                task_id, lambda ctx: ctx["selftest_gate"].update(fingerprint=after.fingerprint)
            )

    def _run_deliver(
        self,
        task_id: int,
        *,
        files: List[str],
        write_zentao_note: bool,
        auto_reply_mr_comments: bool = True,
        dry_run_only: bool = False,
    ) -> None:
        task = self.db.get_task(task_id)
        if not task:
            return
        if not dry_run_only and (blocker := selftest_blocker(task)):
            self.db.add_event(task_id, "SELFTEST_BLOCKED", blocker)
            return
        self.db.update_task(
            task_id,
            status=TaskStatus.DELIVERING.value,
            current_stage="deliver",
            error_message="",
        )
        self._publish_state(task_id)
        ws = self._load_workspace(task)
        head_before = self._get_repo_head_sha(task.get("repo_path") or "")
        run_id = self.db.create_step_run(
            task_id=task_id,
            stage="deliver",
            engine="mr-create.sh",
        )
        try:
            if not dry_run_only:
                verified = rework.snapshot(task, self.config.git.ignored_untracked, ws.read_text(ws.plan_path))
                cleaned = self._clean_local_tests(task, ws, files)
            commits_by_slot = {} if len(get_task_bound_repos(task)) > 1 else None
            rc, cmd_display, output = execute_multi_repo_mr_deliver(
                self.config,
                task=task,
                workspace=ws,
                selected_files=files,
                commits_by_slot=commits_by_slot,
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
            self._keep_verified_version(task_id, ws, verified, cleaned)
            # 先保存各仓 MR 和本轮交付结果，最后转为 DELIVERED，避免后台拿旧监听提前回收仓库。
            refreshed_deliv = self.db.get_task(task_id) or task
            extra_deliv = dict(refreshed_deliv.get("extra_context") or {})
            if self.config.mr_watch.enabled and task.get("repo_path") and task.get("branch_name"):
                try:
                    watch = discover_task_mrs(refreshed_deliv, self.config, after_delivery=True)
                    extra_deliv["mr_watch"] = watch
                    self.db.update_task(task_id, extra_context=extra_deliv)
                    mr_desc = ", ".join(
                        f"{m['project_path']}!{m['iid']}({m['target']})"
                        for m in watch["mrs"] if m.get("state") == "opened"
                    )
                    if mr_desc:
                        self.db.add_event(
                            task_id,
                            "MR_WATCH_REGISTERED",
                            f"已开启 GitLab MR 评审意见监听（{mr_desc}，每 {self.config.mr_watch.poll_interval_sec // 60} 分钟 0 额度轮询）",
                        )
                    if watch["error_message"]:
                        self.db.add_event(task_id, "MR_WATCH_REGISTER_WARN", watch["error_message"])
                except Exception as watch_exc:
                    self.db.add_event(
                        task_id, "MR_WATCH_REGISTER_WARN",
                        f"自动登记 MR 评审监听跳过（可稍后在页面点立即拉取）: {str(watch_exc)[:200]}",
                    )

            delivered_fixed_cnt = 0
            commit_sha = ""
            commit_title = ""
            if commits_by_slot is None and task.get("repo_path") and Path(task["repo_path"]).exists():
                try:
                    import subprocess as _sp

                    _sha_p = _sp.run(
                        ["git", "-C", task["repo_path"], "rev-parse", "--short", "HEAD"],
                        capture_output=True,
                        text=True,
                        timeout=8,
                    )
                    if _sha_p.returncode == 0:
                        commit_sha = (_sha_p.stdout or "").strip()
                    _msg_p = _sp.run(
                        ["git", "-C", task["repo_path"], "log", "-1", "--pretty=%s"],
                        capture_output=True,
                        text=True,
                        timeout=8,
                    )
                    if _msg_p.returncode == 0:
                        commit_title = (_msg_p.stdout or "").strip()
                except Exception:
                    pass

            draft_replies = (ws.read_mr_draft().get("mr_comment_replies") or {})
            if not isinstance(draft_replies, dict):
                draft_replies = {}
            if extra_deliv.get("mr_watch"):
                updated_w, delivered_fixed_cnt = mark_watch_fixing_delivered(
                    extra_deliv["mr_watch"],
                    commit_sha=commit_sha,
                    commit_title=commit_title,
                    commits_by_slot=commits_by_slot,
                    draft_replies=draft_replies,
                )
                if delivered_fixed_cnt > 0:
                    extra_deliv["mr_watch"] = updated_w
                    self.db.update_task(task_id, extra_context=extra_deliv)
                if auto_reply_mr_comments and self.mr_poller is not None:
                    try:
                        rep_res = self.mr_poller.auto_reply_after_deliver(
                            task_id,
                            commit_sha=commit_sha,
                            commits_by_slot=commits_by_slot,
                            draft_replies=draft_replies,
                        )
                        if rep_res.get("fail_count"):
                            self.db.add_event(
                                task_id,
                                "MR_AUTO_REPLY_WARN",
                                f"自动回复 MR 评论部分失败（成功 {rep_res.get('ok_count', 0)} 条，失败 {rep_res.get('fail_count', 0)} 条，可在 9.交付 页签一键补发）",
                            )
                    except Exception as rep_exc:
                        self.db.add_event(
                            task_id,
                            "MR_AUTO_REPLY_WARN",
                            f"自动回复 MR 评论异常（已保留在 9.交付 页签供一键补发）: {str(rep_exc)[:200]}",
                        )
                elif delivered_fixed_cnt > 0:
                    self.db.add_event(
                        task_id,
                        "MR_FIX_READY_TO_REPLY",
                        f"本轮修复已推送（{commit_sha or '最新提交'}），有 {delivered_fixed_cnt} 条已修复评论可在控制台一键批量回复并 Resolve",
                    )

            jobs_summary = delivery_job_summary(self.config, task, ws, output)
            if jobs_summary:
                try:
                    ws.write_text(ws.deliver_result_path, f"{output.rstrip()}\n\n{jobs_summary}\n")
                except OSError:
                    jobs_summary += "\n交付结果文件写入失败，请查看轨迹"
                self.db.add_event(task_id, "TEST_XXL_JOB", jobs_summary)

            if openspec_flow.enabled(task):
                # 第 11 阶段只归档本轮真实交付的版本，预演、未交付的修订稿不入库。
                self.db.mutate_extra_context(task_id, lambda ex: ex.update(
                    delivered_spec=openspec_flow.current(task)["version"]))
            self.db.update_task(
                task_id,
                status=TaskStatus.DELIVERED.value,
                current_stage="deliver",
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
                + (f"{jobs_summary}\n\n" if jobs_summary else "")
                + f"{format_next_actions_menu(TaskStatus.DELIVERED.value, task['zentao_id'])}\n"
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
            head_after = self._get_repo_head_sha(task.get("repo_path") or "")
            if head_before and head_after == head_before:
                # 在 git commit 之前即被拦截（如 git diff --check / 禅道预检），未产生任何外部写副作用，安全退回闸门 B
                try:
                    subprocess.run(
                        ["git", "-C", str(task["repo_path"]), "reset", "-q"],
                        capture_output=True,
                        timeout=15,
                    )
                except Exception:
                    pass
                err_txt = str(exc)[:500]
                self.db.finish_step_run(
                    run_id,
                    status="FAILED",
                    exit_code=1,
                    summary=err_txt[:400],
                )
                self.db.update_task(
                    task_id,
                    status=TaskStatus.WAIT_MR_APPROVAL.value,
                    current_stage="draft_mr",
                    error_message=err_txt,
                )
                self.db.add_event(
                    task_id,
                    "DELIVER_PRECOMMIT_BLOCKED",
                    f"交付在提交前被预检拦截（未产生提交/推送/禅道备注），已自动退回闸门 B：{err_txt[:300]}",
                )
                self._publish_state(task_id)
                self._notify(
                    task_id,
                    f"【交付预检拦截 · 已退回闸门B】#{task['zentao_id']} {task['title']}\n"
                    f"原因：{err_txt}\n\n"
                    f"尚未产生 git commit / push / 禅道备注，已自动退回闸门 B，修正后可直接在闸门 B 重新批准交付：\n"
                    f"{format_next_actions_menu(TaskStatus.WAIT_MR_APPROVAL.value, task['zentao_id'])}\n"
                    f"控制台：{self._task_url(task_id)}",
                )
                return
            self._fail_task(task_id, "deliver", str(exc))

    @staticmethod
    def _get_repo_head_sha(repo_path: str | Path) -> str:
        p = Path(repo_path) if repo_path else None
        if not p or not p.exists():
            return ""
        try:
            proc = subprocess.run(
                ["git", "-C", str(p), "rev-parse", "HEAD"],
                capture_output=True,
                text=True,
                timeout=8,
            )
            return (proc.stdout or "").strip() if proc.returncode == 0 else ""
        except Exception:
            return ""
