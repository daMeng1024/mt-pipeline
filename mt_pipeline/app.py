"""FastAPI 后端应用：提供 8 阶段流水线 API、多轮续聊、SSE 实时推流与本地静态控制台。"""

from __future__ import annotations

from mt_pipeline import manual_takeover, openspec_flow, spec_library

import asyncio
import base64
import html as html_lib
import json
import os
import queue
import re
import shutil
import subprocess
import threading
import time
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any, AsyncIterator, Dict, List, Optional, Sequence, Tuple
from urllib.parse import quote

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import (
    FileResponse,
    HTMLResponse,
    PlainTextResponse,
    Response,
    StreamingResponse,
)
from fastapi.staticfiles import StaticFiles

from mt_pipeline.acceptance import AcceptanceRequest
from mt_pipeline.acceptance_confirmation import (
    ConfirmAcceptanceRequest, confirmation_view, current_confirmation, validate_confirmation,
)
from mt_pipeline.acceptance_policy import acceptance_mode, acceptance_passed
from mt_pipeline.config import AppConfig, load_config
from mt_pipeline.cron_admin import CronAdmin, build_cron_router
from mt_pipeline.cron_ai import CronAiAssistant, build_cron_ai_router
from mt_pipeline.memory_web import MemoryWebProxy, build_memory_router
from mt_pipeline.odc_tickets import OdcTicketDesk, build_odc_router
from mt_pipeline.db import Database
from mt_pipeline import case_revision, plan_review, requirement_sync, rework
from mt_pipeline.engines import format_takeover_command
from mt_pipeline.engine_defaults import GlobalEngineDefaultsManager
from mt_pipeline.engine_models import EngineModelCatalog
from mt_pipeline.gates import (
    detect_cross_task_file_conflicts, evaluate_proof_of_work, parse_review_verdict,
)
from mt_pipeline.stage_results import current_selftest, ignore_review_blocker, selftest_blocker, unit_only_blocker
from mt_pipeline.models import (
    AbsorbProductReplyRequest,
    ApproveMrRequest,
    ApprovePlanRequest,
    ChatPlanRequest,
    PlanReviewRequest,
    ClarifyRequirementRequest,
    CodeFeedbackRequest,
    ConfirmSelftestRequest,
    CreateTaskRequest,
    EnqueueInboxRequest,
    GlobalEngineDefaultsRequest,
    MrWatchAbsorbProductRepliesRequest,
    MrWatchFixRequest,
    MrWatchPrepareProductQARequest,
    MrWatchProductAnswersRequest,
    MrWatchReplyResolveRequest,
    MrWatchToggleRequest,
    RaiseBudgetRequest,
    RejectPlanRequest,
    RetryStageRequest,
    ReviewDecisionRequest,
    SendProductInquiryRequest,
    TaskStatus,
    UpdateDraftRequest,
    UpdateProductInquiryRequest,
    UpdateQuotaConfigRequest,
    UpdateRequirementRequest,
    SyncRequirementRequest,
    UploadAttachmentRequest,
    MasterReleaseRequest,
    ReleaseFollowupRequest,
)
from mt_pipeline.xxl_job import FollowupError
from mt_pipeline.dingtalk_bot import DingTalkControlPoller
from mt_pipeline.master_release import (
    MasterReleaseCoordinator,
    MasterReleaseError,
    MasterReleasePoller,
    MasterReleaseReport,
    derive_task_release_status,
    format_master_release_markdown,
)
from mt_pipeline.mr_deliver import zentao_note_delivered
from mt_pipeline.multi_repo import (
    collect_task_changed_files,
    get_task_bound_repos,
    get_task_target_projects,
    infer_projects_from_text,
    known_project_names,
    normalize_project_list,
)
from mt_pipeline.mr_watch import (
    MrReviewPoller,
    MrWatchError,
    filter_resolvable_review_comments,
)
from mt_pipeline.notifier import ShaniuNotifier
from mt_pipeline.quotas import QuotaService
from mt_pipeline.product_qa import (
    ProductQAError,
    ProductReplyPoller,
    adapt_draft_content_for_channel,
    create_task_group,
    format_replies_for_mr_answers,
    format_replies_for_plan_resume,
    get_dingtalk_user_by_id,
    get_self_dingtalk_info,
    search_dingtalk_users,
    send_inquiry_message,
)
from mt_pipeline.repo_pool import RepoPoolManager, list_changed_relative_paths
from mt_pipeline.runner import PipelineRunner
from mt_pipeline.trace import TaskEventBus, prompt_file_path, read_trace_entries
from mt_pipeline.workspace import TaskWorkspace, is_chat_upload_filename
from mt_pipeline.zentao import (
    ZentaoError,
    hydrate_zentao_markdown_images,
    parse_zentao_ref,
    scan_assigned_to_me,
)


class PipelineContext:
    def __init__(self, config: AppConfig) -> None:
        self.config = config
        self.db = Database(config.paths.db_path)
        self.db.sync_repo_slots(config.repo_pool)
        self.repo_pool = RepoPoolManager(config, self.db)
        self.notifier = ShaniuNotifier(config)
        self.event_bus = TaskEventBus()
        self.model_catalog = EngineModelCatalog(agy_bin=config.quotas.agy_bin or "agy")
        self.engine_defaults = GlobalEngineDefaultsManager(
            config, self.db, model_catalog=self.model_catalog
        )
        self.engine_defaults.apply_persisted_on_startup()
        self.runner = PipelineRunner(
            config,
            self.db,
            self.repo_pool,
            self.notifier,
            event_bus=self.event_bus,
            model_catalog=self.model_catalog,
        )
        self.product_poller = ProductReplyPoller(
            config, self.db, self.runner, self.notifier
        )
        self.product_poller.start()
        self.mr_poller = MrReviewPoller(
            config, self.db, self.runner, self.notifier, repo_pool=self.repo_pool
        )
        self.runner.mr_poller = self.mr_poller
        self.mr_poller.start()
        self.quota_service = QuotaService(config)
        self.master_release = MasterReleaseCoordinator(
            config,
            self.db,
            self.repo_pool,
            self.notifier,
            runner=self.runner,
            event_bus=self.event_bus,
        )
        self.master_release_poller = MasterReleasePoller(
            config,
            self.master_release,
            self.notifier,
        )
        self.master_release_poller.start()
        self.dingtalk_poller = DingTalkControlPoller(
            config,
            self.db,
            self.runner,
            self.notifier,
            self.repo_pool,
            self.mr_poller,
            quota_service=self.quota_service,
            master_release=self.master_release,
        )
        self.dingtalk_poller.start()
        self._inbox_cache: Optional[Dict[str, Any]] = None
        self._inbox_cache_ts: float = 0.0


def compute_plan_chat_session_stats(
    step_runs: List[Dict[str, Any]],
    messages: List[Dict[str, Any]],
    active_session_id: str,
    fresh_hint_rounds: int,
) -> Dict[str, Any]:
    """按 analyze 阶段的真实 session_id 精确计算「第几次会话 · 第几轮」，仅对当前会话判断上下文腐化。"""
    analyze_runs = [
        r
        for r in reversed(step_runs)
        if r.get("stage") == "analyze"
        and r.get("status") in ("SUCCESS", "RUNNING")
    ]
    total_user_rounds = sum(
        1 for m in messages if m.get("stage") == "analyze" and m.get("role") == "user"
    )

    ordered_sids: List[str] = []
    counts_by_sid: Dict[str, int] = {}
    for r in analyze_runs:
        sid = str(r.get("session_id") or "").strip()
        if not sid:
            continue
        if sid not in counts_by_sid:
            ordered_sids.append(sid)
            counts_by_sid[sid] = 0
        counts_by_sid[sid] += 1

    active_sid = str(active_session_id or "").strip()
    if active_sid and active_sid not in counts_by_sid:
        ordered_sids.append(active_sid)
        counts_by_sid[active_sid] = 0

    if ordered_sids:
        current_sid = active_sid if active_sid in counts_by_sid else ordered_sids[-1]
        session_index = ordered_sids.index(current_sid) + 1
        session_round = counts_by_sid[current_sid]
        session_resume_rounds = max(0, session_round - 1)
        total_rounds = sum(counts_by_sid.values())
    else:
        session_index = 1 if (analyze_runs or total_user_rounds) else 0
        session_round = len(analyze_runs) or total_user_rounds
        session_resume_rounds = total_user_rounds
        total_rounds = session_round
        current_sid = ""

    session_order_map = {sid: idx + 1 for idx, sid in enumerate(ordered_sids)}
    fresh_hint = fresh_hint_rounds > 0 and session_resume_rounds >= fresh_hint_rounds
    return {
        "session_index": session_index,
        "session_count": len(ordered_sids) or session_index,
        "session_round": session_round,
        "session_resume_rounds": session_resume_rounds,
        "total_rounds": total_rounds,
        "total_user_rounds": total_user_rounds,
        "current_session_id": current_sid,
        "session_order": session_order_map,
        "fresh_hint": fresh_hint,
        "fresh_hint_threshold": fresh_hint_rounds,
    }


def create_app(config: Optional[AppConfig] = None) -> FastAPI:
    cfg = config or load_config()
    ctx = PipelineContext(cfg)

    def guard_taken_over_task(request: Request) -> None:
        # 所有任务写入口共用，避免旧页面在启动线程前修改会话、审批或任务状态。
        key = request.path_params.get("task_id")
        if request.method in {"POST", "PUT", "PATCH", "DELETE"} and key and str(key).isdecimal():
            task = ctx.db.get_task(int(key))
            if task and task["status"] == TaskStatus.MANUAL_TAKEOVER:
                raise HTTPException(409, "任务已由人工接管，仅支持查看历史记录")

    app = FastAPI(title="mt-pipeline 研发自动化流水台", version="0.4.0",
                  dependencies=[Depends(guard_taken_over_task)])
    app.state.ctx = ctx

    web_root = Path(__file__).resolve().parent.parent / "web"
    static_dir = web_root / "static"
    static_dir.mkdir(parents=True, exist_ok=True)
    app.mount("/static", StaticFiles(directory=str(static_dir)), name="static")

    web_index = web_root / "index.html"

    @app.middleware("http")
    async def no_cache_local_assets(request: Request, call_next):
        resp = await call_next(request)
        p = request.url.path
        if p == "/" or (p.startswith("/static/") and not p.startswith("/static/vendor/")):
            resp.headers["Cache-Control"] = "no-cache, no-store, must-revalidate"
            resp.headers["Pragma"] = "no-cache"
        return resp

    @app.get("/", include_in_schema=False)
    def serve_index() -> FileResponse:
        if not web_index.exists():
            raise HTTPException(status_code=404, detail="web/index.html 不存在")
        return FileResponse(str(web_index))

    @app.get("/api/health")
    def health() -> Dict[str, Any]:
        return {
            "ok": True,
            "version": "0.4.0",
            "base_url": ctx.config.server.base_url,
            "notifications_enabled": ctx.config.notifications.enabled,
            "pipeline": ctx.config.pipeline.model_dump(),
            "mr_watch": ctx.config.mr_watch.model_dump(),
            "dingtalk_control": ctx.dingtalk_poller.get_status(),
            "quotas": {
                **ctx.config.quotas.model_dump(),
                "cache_ttl_sec": ctx.quota_service.cache_ttl_sec,
            },
            "projects_config": {
                k: v.model_dump() for k, v in ctx.config.projects.items()
            },
            "default_engines": {
                st: ctx.runner.resolve_stage_engine({"engine_overrides": {}}, st).model_dump()
                for st in ("clarify", "analyze", "implement", "selftest", "review", "draft_mr")
            },
            "projects": sorted({r.project for r in ctx.config.repo_pool}),
            "features": {
                "cron_admin": ctx.config.cron_admin.enabled,
                "memory_web": ctx.config.memory_web.enabled,
                "master_release": True,
                "acceptance_preview": True,
            },
        }

    # ---------- 钉钉专属控制群状态与手动触发轮询 ----------
    @app.get("/api/dingtalk-control/status")
    def get_dingtalk_control_status() -> Dict[str, Any]:
        return ctx.dingtalk_poller.get_status()

    @app.post("/api/dingtalk-control/poll")
    def poll_dingtalk_control_now() -> Dict[str, Any]:
        try:
            return ctx.dingtalk_poller.poll_once()
        except Exception as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    # ---------- AI 套餐额度只读总览（Claude / AGY，0 AI 额度） ----------
    @app.get("/api/quotas")
    def get_quotas(refresh: bool = False) -> Dict[str, Any]:
        return ctx.quota_service.get_quotas(refresh=refresh)

    @app.post("/api/quotas/config")
    def update_quota_config(req: UpdateQuotaConfigRequest) -> Dict[str, Any]:
        try:
            updated = ctx.quota_service.update_cache_ttl(req.cache_ttl_sec)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return {"ok": True, **updated}

    # ---------- 各引擎可选模型与思考强度（CLI 实时拉取，缓存 10 分钟） ----------
    @app.get("/api/engines/models")
    def get_engine_models(refresh: bool = False) -> Dict[str, Any]:
        return ctx.model_catalog.get(refresh=refresh)

    # ---------- 全局默认 AI 引擎 / 模型 / 思考强度 / 预算（写 SQLite global_settings，即时热生效） ----------
    @app.get("/api/settings/engines")
    def get_global_engine_defaults() -> Dict[str, Any]:
        return ctx.engine_defaults.get_snapshot()

    @app.put("/api/settings/engines")
    def update_global_engine_defaults(req: GlobalEngineDefaultsRequest) -> Dict[str, Any]:
        try:
            updated = ctx.engine_defaults.update(
                max_task_cost_usd=req.max_task_cost_usd,
                stages=req.stages,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return {"ok": True, **updated}

    @app.delete("/api/settings/engines")
    def reset_global_engine_defaults() -> Dict[str, Any]:
        updated = ctx.engine_defaults.reset_to_baseline()
        return {"ok": True, **updated}

    # ---------- 定时任务工作台（当前用户 crontab，写入前备份 + diff 确认） ----------
    if cfg.cron_admin.enabled:
        cron_admin = CronAdmin.from_config(cfg)
        app.include_router(build_cron_router(cron_admin))
        app.include_router(build_cron_ai_router(CronAiAssistant.from_config(cfg, cron_admin)))

    # ---------- ODC 工单页（汇总上线工单与手工工单，按最新 SQL 重新提单） ----------
    odc_desk = OdcTicketDesk(ctx.master_release)
    app.include_router(build_odc_router(odc_desk))

    # ---------- 本地记忆库看板（按需拉起本机 mem web + 同源反代，0 AI 额度） ----------
    if cfg.memory_web.enabled:
        memory_proxy = MemoryWebProxy.from_config(cfg)
        app.state.memory_proxy = memory_proxy
        app.include_router(build_memory_router(memory_proxy))

    # ---------- 禅道待办池（指派给我的 Bug / Task） ----------
    @app.get("/api/zentao/inbox")
    def get_zentao_inbox(refresh: bool = False) -> Dict[str, Any]:
        now_m = time.monotonic()
        if (
            refresh
            or ctx._inbox_cache is None
            or (now_m - ctx._inbox_cache_ts) > 60.0
        ):
            try:
                scanned = scan_assigned_to_me(ctx.config)
            except ZentaoError as exc:
                raise HTTPException(status_code=502, detail=str(exc)) from exc
            except Exception as exc:
                raise HTTPException(
                    status_code=502, detail=f"扫描禅道待办失败: {exc}"
                ) from exc
            scanned["fetched_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            ctx._inbox_cache = scanned
            ctx._inbox_cache_ts = now_m

        # 对照本地流水台，标记已入台的任务防止重复拉入
        existing_tasks = ctx.db.list_tasks(limit=300)
        by_key: Dict[tuple[str, str], Dict[str, Any]] = {}
        for t in existing_tasks:
            if t.get("status") == TaskStatus.CANCELLED.value:
                continue
            k = (str(t.get("item_type") or "task"), str(t.get("zentao_id") or ""))
            if k not in by_key:
                by_key[k] = t

        items_enriched: List[Dict[str, Any]] = []
        for it in ctx._inbox_cache.get("items") or []:
            k = (it["item_type"], str(it["zentao_id"]))
            matched = by_key.get(k)
            items_enriched.append(
                {
                    **it,
                    "in_pipeline": bool(matched),
                    "pipeline_task_id": matched["id"] if matched else None,
                    "pipeline_status": matched["status"] if matched else None,
                }
            )

        return {
            **ctx._inbox_cache,
            "items": items_enriched,
        }

    def _planning_engines(mode, overrides):
        if mode != "openspec":
            return overrides
        analyze = overrides.get("analyze") or {}
        if analyze.get("engine") not in (None, "", "codex", "mock"):
            raise HTTPException(400, "OpenSpec 分析请选择 Codex")
        default = ctx.config.engines.get("analyze")
        engine = analyze.get("engine") or ("mock" if default and default.engine == "mock" else "codex")
        return {**overrides, "analyze": {**analyze, "engine": engine}}

    @app.post("/api/zentao/inbox/enqueue")
    def enqueue_zentao_inbox(req: EnqueueInboxRequest) -> Dict[str, Any]:
        existing_tasks = ctx.db.list_tasks(limit=300)
        active_keys = {
            (str(t.get("item_type") or "task"), str(t.get("zentao_id") or "")): t
            for t in existing_tasks
            if t.get("status")
            not in (TaskStatus.CANCELLED.value, TaskStatus.DELIVERED.value)
        }

        created: List[Dict[str, Any]] = []
        skipped: List[Dict[str, Any]] = []

        for item in req.items:
            key = (item.item_type.value, str(item.zentao_id).strip())
            if key in active_keys:
                ex = active_keys[key]
                skipped.append(
                    {
                        "zentao_id": item.zentao_id,
                        "item_type": item.item_type.value,
                        "reason": f"已在流水台中（任务 #{ex['id']}，状态 {ex['status']}）",
                        "pipeline_task_id": ex["id"],
                    }
                )
                continue

            item_type, zentao_id, zentao_url = parse_zentao_ref(
                f"{item.item_type.value}-{item.zentao_id}",
                item.item_type.value,
                base_url=ctx.config.paths.zentao_base_url,
            )
            known_projs = known_project_names(ctx.config)
            inferred_list = infer_projects_from_text(
                item.title or "",
                "",
                projects=ctx.config.projects,
                default_project=known_projs[0] if known_projs else "trade_cloud",
            )
            explicit_proj = (item.project or "").strip()
            init_proj = explicit_proj or (inferred_list[0] if inferred_list else "trade_cloud")
            inbox_extra: Dict[str, Any] = {
                "source": "zentao_inbox",
                "planning_mode": item.planning_mode,
                "auto_detect_project": not bool(explicit_proj),
            }
            if item.repo_slot:
                inbox_extra["preferred_slots"] = {init_proj: item.repo_slot}

            task = ctx.db.create_task(
                zentao_id=zentao_id,
                item_type=item_type,
                zentao_url=zentao_url,
                title=item.title or f"禅道 {item_type}-{zentao_id}",
                project=init_proj,
                selftest_mode=item.selftest_mode.value,
                user_notes=item.user_notes,
                repo_slot=None,
                extra_context=inbox_extra,
                engine_overrides=_planning_engines(item.planning_mode, {}),
            )
            ctx.db.add_event(
                task["id"],
                "TASK_CREATED",
                f"从禅道待办池选入：{item_type}-{zentao_id}（初判项目：{init_proj}，分析后自动确认仓库，自测模式：{item.selftest_mode.value}）",
            )
            if req.auto_start:
                ctx.runner.start_to_plan_gate(task["id"])
                task = ctx.db.get_task(task["id"]) or task
            task["is_running"] = ctx.runner.is_running(task["id"])
            created.append(task)
            active_keys[key] = task

        return {"created": created, "skipped": skipped}

    # ---------- 仓库池 ----------
    @app.get("/api/repos")
    def list_repos() -> Dict[str, Any]:
        return {"repos": ctx.repo_pool.list_slots_with_live_status()}

    @app.post("/api/repos/{slot_name}/release")
    def release_repo(slot_name: str) -> Dict[str, Any]:
        slot = ctx.db.get_repo_slot(slot_name)
        if not slot:
            raise HTTPException(status_code=404, detail=f"未找到仓库槽位: {slot_name}")
        lock_tid = slot.get("lock_task_id")
        if lock_tid and ctx.runner.is_running(int(lock_tid)):
            raise HTTPException(
                status_code=409,
                detail=f"任务 #{lock_tid} 正在运行中，无法释放槽位 {slot_name}",
            )
        ctx.db.release_repo_slot(slot_name)
        if lock_tid:
            ctx.repo_pool.unbind_finished_task_on_manual_release(
                slot_name, int(lock_tid)
            )
            ctx.db.add_event(
                int(lock_tid), "REPO_RELEASED", f"人工释放仓库槽位 {slot_name}"
            )
        return {"ok": True, "slot": slot_name}

    # ---------- 任务管理 ----------
    def _enrich_task_release_fields(
        t: Dict[str, Any], promoted_ids: Sequence[str]
    ) -> None:
        rel_phase, rel_label = derive_task_release_status(t, promoted_ids)
        t["release_phase"] = rel_phase
        t["release_label"] = rel_label

    @app.get("/api/tasks")
    def list_tasks() -> Dict[str, Any]:
        tasks = ctx.db.list_tasks(limit=100)
        promoted_ids = (
            ctx.master_release.get_overview_state().get("promoted_zentao_ids") or []
        )
        for t in tasks:
            t["is_running"] = ctx.runner.is_running(t["id"])
            _enrich_task_release_fields(t, promoted_ids)
        return {"tasks": tasks}

    @app.post("/api/tasks")
    def create_task(req: CreateTaskRequest) -> Dict[str, Any]:
        try:
            item_type, zentao_id, zentao_url = parse_zentao_ref(
                req.zentao_ref,
                req.item_type.value if req.item_type else None,
                base_url=ctx.config.paths.zentao_base_url,
            )
        except ZentaoError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

        known_projs = known_project_names(ctx.config)
        preset_targets = normalize_project_list(
            req.target_projects, known_projs, fallback_project=req.project
        )
        primary_proj = preset_targets[0] if preset_targets else req.project
        if req.planning_mode == "openspec" and len(preset_targets) != 1:
            raise HTTPException(400, "OpenSpec 仅支持单仓任务")
        extra_ctx: Dict[str, Any] = {
            "planning_mode": req.planning_mode,
            "skip_zentao_fetch": req.skip_zentao_fetch,
            "manual_title": req.manual_title,
            "manual_desc": req.manual_desc,
            "existing_branch": req.existing_branch,
            "auto_detect_project": bool(req.auto_detect_project),
            "target_projects": preset_targets,
        }
        if req.repo_slot:
            extra_ctx["preferred_slots"] = {primary_proj: req.repo_slot}

        task = ctx.db.create_task(
            zentao_id=zentao_id,
            item_type=item_type,
            zentao_url=zentao_url,
            title=req.manual_title or f"禅道 {item_type}-{zentao_id}",
            project=primary_proj,
            selftest_mode=req.selftest_mode.value,
            test_command=req.test_command.strip(),
            user_notes=req.user_notes,
            repo_slot=None,
            branch_name=req.existing_branch or None,
            engine_overrides=_planning_engines(req.planning_mode, req.engine_overrides),
            extra_context=extra_ctx,
        )
        ctx.db.add_event(
            task["id"],
            "TASK_CREATED",
            f"手工录单：{item_type}-{zentao_id}（目标项目：{', '.join(preset_targets)}，自测模式：{req.selftest_mode.value}）",
        )

        if req.auto_start:
            ctx.runner.start_to_plan_gate(task["id"])
            task = ctx.db.get_task(task["id"]) or task

        task["is_running"] = ctx.runner.is_running(task["id"])
        return {"task": task}

    @app.get("/api/tasks/{task_id}/spec-library")
    def search_specs(task_id: int, q: str = "") -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task or not openspec_flow.enabled(task):
            raise HTTPException(404, "未找到 OpenSpec 任务")
        root = ctx.config.paths.agent_workspace_root
        try:
            if q.strip():
                refs = spec_library.search(root, task["project"], q.strip())
            elif openspec_flow.current(task).get("module"):
                ws = TaskWorkspace(root, task["workspace_dir"])
                openspec_flow.read(task, ws)
                file = ws.dir / "versions" / openspec_flow.current(task)["version"] / "library.json"
                refs = json.loads(file.read_text(encoding="utf-8"))["refs"]
            else:
                refs = []
        except (ValueError, OSError) as exc:
            raise HTTPException(409, "长期规格读取失败，请核对版本和目录") from exc
        return {"items": refs}

    @app.post("/api/tasks/{task_id}/spec-library/archive")
    def retry_archive(task_id: int, spec_version: str) -> Dict[str, Any]:
        if ctx.runner.is_running(task_id):
            raise HTTPException(409, "任务正在执行中")
        try:
            return spec_library.archive(ctx.db, ctx.config.paths.agent_workspace_root, task_id, spec_version)
        except ValueError as exc:
            raise HTTPException(409, str(exc)) from exc
        except OSError as exc:
            raise HTTPException(409, "请检查本地规格与归档目录") from exc

    @app.get("/api/tasks/{task_id}")
    def get_task_detail(task_id: int) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")

        task["is_running"] = ctx.runner.is_running(task_id)
        task["can_take_over"] = not task["is_running"] and task["status"] in manual_takeover.ELIGIBLE
        artifacts: Dict[str, Any] = {}
        proof_of_work: Optional[Dict[str, Any]] = None
        if task.get("workspace_dir"):
            ws = TaskWorkspace(
                ctx.config.paths.agent_workspace_root, task["workspace_dir"]
            )
            artifacts = ws.snapshot_artifacts()
            task["selftest_gate"] = current_selftest(task, ws)
            task["review_issues"] = parse_review_verdict(ws.read_text(ws.review_report_path)).issues \
                if ws.review_report_path.exists() else []
            sync_info = requirement_sync.status(ctx.db, task_id, artifacts["plan_md"])
            artifacts["requirement_sync"] = {
                key: sync_info[key] for key in ("pending", "failed", "plan_hash")
            }
            raw_zt = artifacts.get("zentao_md") or ""
            if "[图片:" in raw_zt:
                hydrated_zt = hydrate_zentao_markdown_images(
                    raw_zt,
                    task_id=task_id,
                    workspace=ws,
                    zentao_api_script=ctx.config.paths.zentao_api_script,
                )
                if hydrated_zt != raw_zt:
                    artifacts["zentao_md"] = hydrated_zt
                    if ws.zentao_md_path.exists() and not openspec_flow.enabled(task):
                        ws.write_text(ws.zentao_md_path, hydrated_zt)
            if artifacts.get("selftest_progress"):
                artifacts["selftest_progress"]["stall_alert_min"] = (
                    ctx.config.pipeline.selftest_stall_alert_min
                )
            artifacts["plan_review"] = plan_review.load_review(ws)
            artifacts["external_api_scope"] = rework.external_api_scope(artifacts["plan_md"])
            proof_of_work = evaluate_proof_of_work(task, ws)

        # 接管后原槽位可能属于另一任务，不再将该目录的实时改动归到本单。
        changed_files = [] if task["status"] == TaskStatus.MANUAL_TAKEOVER else collect_task_changed_files(
            task, ctx.config.git.ignored_untracked
        )

        running_task_statuses = {
            TaskStatus.INTAKE.value,
            TaskStatus.ANALYZING.value,
            TaskStatus.IMPLEMENTING.value,
            TaskStatus.BUILDING_TESTING.value,
            TaskStatus.SELFTESTING.value,
            TaskStatus.REVIEWING.value,
            TaskStatus.DRAFTING_MR.value,
            TaskStatus.DELIVERING.value,
        }
        step_runs = ctx.db.list_step_runs(task_id)
        live_progress: Optional[Dict[str, Any]] = None
        active_run = next((r for r in step_runs if r.get("status") == "RUNNING"), None)
        if active_run and (
            task["is_running"] or task.get("status") in running_task_statuses
        ):
            elapsed_sec = 0
            try:
                started = datetime.strptime(
                    active_run["started_at"], "%Y-%m-%d %H:%M:%S"
                )
                elapsed_sec = max(0, int((datetime.now() - started).total_seconds()))
            except Exception:
                pass
            trace_entries = (
                read_trace_entries(active_run["trace_path"], limit=80)
                if active_run.get("trace_path")
                else []
            )
            log_tail = ""
            lp = active_run.get("log_path") or ""
            if lp and Path(lp).exists():
                lines = Path(lp).read_text(encoding="utf-8", errors="replace").splitlines()
                log_tail = "\n".join(lines[-40:])
            live_progress = {
                "run_id": active_run["id"],
                "stage": active_run["stage"],
                "engine": active_run["engine"],
                "model": active_run["model"],
                "session_id": active_run.get("session_id") or "",
                "started_at": active_run["started_at"],
                "elapsed_sec": elapsed_sec,
                "summary": active_run.get("summary") or "执行中...",
                "trace_entries": trace_entries,
                "log_tail": log_tail,
                "is_alive": task["is_running"],
            }

        # 生成一键终端接管命令（按最近 session_id）
        takeover_commands: Dict[str, str] = {}
        smap = task.get("session_map") or {}
        if task.get("repo_path"):
            for stage_key, sid in smap.items():
                eng = ctx.runner.resolve_stage_engine(task, stage_key).engine
                cmd_str = format_takeover_command(eng, task["repo_path"], sid)
                if cmd_str:
                    takeover_commands[stage_key] = cmd_str

        messages = ctx.db.list_messages(task_id)
        plan_chat_session = compute_plan_chat_session_stats(
            step_runs=step_runs,
            messages=messages,
            active_session_id=str(smap.get("analyze") or ""),
            fresh_hint_rounds=ctx.config.pipeline.plan_chat_fresh_hint_rounds,
        )
        extra_ctx = task.get("extra_context") or {}
        override_total = extra_ctx.get("max_task_cost_usd_override")
        effective_budget = float(
            override_total
            if override_total is not None
            else (ctx.config.pipeline.max_task_cost_usd or 0.0)
        )
        ai_stages = ("clarify", "analyze", "implement", "selftest", "review", "draft_mr")
        overrides_map = task.get("engine_overrides") or {}
        stage_budgets: Dict[str, Any] = {}
        for st in ai_stages:
            base_cfg = ctx.runner.resolve_stage_engine({"engine_overrides": {}}, st)
            eff_cfg = ctx.runner.resolve_stage_engine(task, st)
            st_ov = overrides_map.get(st) if isinstance(overrides_map.get(st), dict) else {}
            stage_budgets[st] = {
                "engine": eff_cfg.engine,
                "model": eff_cfg.model or "",
                "default_engine": base_cfg.engine,
                "default_model": base_cfg.model or "",
                "effort": eff_cfg.effort or "",
                "default_effort": base_cfg.effort or "",
                "limit_usd": float(eff_cfg.max_budget_usd or 0.0),
                "default_usd": float(base_cfg.max_budget_usd or 0.0),
                "max_tool_calls": int(eff_cfg.max_tool_calls or 0),
                "default_tool_calls": int(base_cfg.max_tool_calls or 0),
                "overridden": (
                    eff_cfg.engine != base_cfg.engine
                    or (eff_cfg.model or "") != (base_cfg.model or "")
                    or (eff_cfg.effort or "") != (base_cfg.effort or "")
                    or abs(float(eff_cfg.max_budget_usd or 0.0) - float(base_cfg.max_budget_usd or 0.0)) > 1e-6
                    or int(eff_cfg.max_tool_calls or 0) != int(base_cfg.max_tool_calls or 0)
                ),
            }

        mr_watch_data = extra_ctx.get("mr_watch") or None
        if isinstance(mr_watch_data, dict) and mr_watch_data.get("pending_comments"):
            old_pend = list(mr_watch_data.get("pending_comments") or [])
            cleaned_pend = filter_resolvable_review_comments(old_pend, watch=mr_watch_data)
            if len(cleaned_pend) != len(old_pend):
                mr_watch_data = {**mr_watch_data, "pending_comments": cleaned_pend}
                extra_ctx = {**extra_ctx, "mr_watch": mr_watch_data}
                ctx.db.update_task(task_id, extra_context=extra_ctx)
        if (
            isinstance(mr_watch_data, dict)
            and artifacts.get("mr_triage_md")
            and mr_watch_data.get("pending_comments")
            and not any(isinstance(c.get("triage"), dict) for c in mr_watch_data["pending_comments"])
        ):
            try:
                sync_res = ctx.mr_poller.sync_triage_from_md(task_id, artifacts["mr_triage_md"])
                if sync_res.get("matched_count"):
                    mr_watch_data = sync_res.get("mr_watch") or mr_watch_data
            except Exception:
                pass

        mr_product_inquiry = None
        if isinstance(mr_watch_data, dict) and mr_watch_data.get("product_qa_inquiry_id"):
            try:
                mr_product_inquiry = ctx.db.get_inquiry(int(mr_watch_data["product_qa_inquiry_id"]))
            except Exception:
                mr_product_inquiry = None

        promoted_ids = (
            ctx.master_release.get_overview_state().get("promoted_zentao_ids") or []
        )
        _enrich_task_release_fields(task, promoted_ids)
        master_release_ctx = extra_ctx.get("master_release") or None

        known_projs_detail = known_project_names(ctx.config)
        task_targets_detail = get_task_target_projects(task, known_projs_detail)
        if task.get("status") in (TaskStatus.CANCELLED, TaskStatus.MANUAL_TAKEOVER) or task.get("release_phase") == "merged":
            live_file_conflicts: List[Dict[str, Any]] = []
        else:
            cand_for_conflict = (
                [f["path"] for f in changed_files]
                or list(extra_ctx.get("touched_files") or [])
                or list(extra_ctx.get("planned_files") or [])
            )
            live_file_conflicts = (
                detect_cross_task_file_conflicts(
                    ctx.db,
                    current_task_id=task_id,
                    project=task["project"],
                    target_projects=task_targets_detail,
                    candidate_files=cand_for_conflict,
                    promoted_zentao_ids=list(promoted_ids),
                )
                if cand_for_conflict
                else []
            )
        return {
            "task": task,
            "target_projects": task_targets_detail,
            "bound_repos": get_task_bound_repos(task),
            "available_projects": known_projs_detail,
            "artifacts": artifacts,
            "proof_of_work": proof_of_work,
            "file_conflicts": live_file_conflicts,
            "mr_watch": mr_watch_data,
            "master_release": master_release_ctx,
            "zentao_note_delivered": zentao_note_delivered(step_runs),
            "mr_product_inquiry": mr_product_inquiry,
            "budget": {
                "spent_usd": float(task.get("total_cost_usd") or 0.0),
                "limit_usd": effective_budget,
                "default_limit_usd": float(ctx.config.pipeline.max_task_cost_usd or 0.0),
                "stage_budgets": stage_budgets,
            },
            "plan_chat_session": plan_chat_session,
            "plan_reviewers": [
                plan_review.engine_label(r.engine)
                for r in plan_review.pick_reviewers(
                    ctx.config, ctx.runner.resolve_stage_engine(task, "analyze").engine
                )
            ],
            "plan_chat_rounds": plan_chat_session["session_resume_rounds"],
            "plan_chat_fresh_hint": plan_chat_session["fresh_hint"],
            "changed_files": changed_files,
            "step_runs": step_runs,
            "acceptance_passed": acceptance_passed(step_runs),
            "acceptance_confirmation": confirmation_view(
                ctx.db, task, step_runs, artifacts.get("acceptance_md") or ""
            ),
            "events": ctx.db.list_events(task_id, limit=80),
            "messages": messages,
            "takeover_commands": takeover_commands,
            "live_progress": live_progress,
            "product_inquiry": ctx.db.get_latest_inquiry(task_id),
        }

    # ---------- SSE 实时事件流 ----------
    @app.get("/api/tasks/{task_id}/stream")
    async def stream_task(task_id: int, request: Request) -> StreamingResponse:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")

        sub_q = ctx.event_bus.subscribe(task_id)

        async def event_gen() -> AsyncIterator[str]:
            try:
                # 立即推送一次连接就绪状态
                init_payload = {
                    "task_id": task_id,
                    "status": task["status"],
                    "current_stage": task["current_stage"],
                    "is_running": ctx.runner.is_running(task_id),
                }
                yield f"event: state\ndata: {json.dumps(init_payload, ensure_ascii=False)}\n\n"

                idle_ticks = 0
                while True:
                    if await request.is_disconnected():
                        break
                    try:
                        item = sub_q.get_nowait()
                        ev_name = item["event"]
                        ev_data = json.dumps(item["data"], ensure_ascii=False)
                        yield f"event: {ev_name}\ndata: {ev_data}\n\n"
                        idle_ticks = 0
                    except queue.Empty:
                        await asyncio.sleep(0.35)
                        idle_ticks += 1
                        if idle_ticks >= 28:  # ~10s 心跳
                            yield ": ping\n\n"
                            idle_ticks = 0
            finally:
                ctx.event_bus.unsubscribe(task_id, sub_q)

        return StreamingResponse(
            event_gen(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )

    @app.get("/api/tasks/{task_id}/runs/{run_id}/log", response_class=PlainTextResponse)
    def get_run_log(task_id: int, run_id: int) -> str:
        runs = ctx.db.list_step_runs(task_id)
        match = next((r for r in runs if r["id"] == run_id), None)
        if not match:
            raise HTTPException(status_code=404, detail="未找到对应执行记录")
        log_path = match.get("log_path") or ""
        if not log_path or not Path(log_path).exists():
            return "(暂无日志文件)"
        return Path(log_path).read_text(encoding="utf-8", errors="replace")

    @app.get("/api/tasks/{task_id}/runs/{run_id}/prompt", response_class=PlainTextResponse)
    def get_run_prompt(task_id: int, run_id: int) -> str:
        runs = ctx.db.list_step_runs(task_id)
        match = next((r for r in runs if r["id"] == run_id), None)
        if not match:
            raise HTTPException(status_code=404, detail="未找到对应执行记录")
        log_path = match.get("log_path") or ""
        pf = prompt_file_path(log_path) if log_path else None
        if not pf or not pf.exists():
            return "（本轮未保存提示词：该功能上线前的执行记录、或非 AI 脚本步骤）"
        return pf.read_text(encoding="utf-8", errors="replace")

    @app.get("/api/tasks/{task_id}/runs/{run_id}/trace")
    def get_run_trace(task_id: int, run_id: int) -> Dict[str, Any]:
        runs = ctx.db.list_step_runs(task_id)
        match = next((r for r in runs if r["id"] == run_id), None)
        if not match:
            raise HTTPException(status_code=404, detail="未找到对应执行记录")
        tp = match.get("trace_path") or ""
        entries = read_trace_entries(tp, limit=500) if tp else []
        return {"run": match, "entries": entries}

    @app.post("/api/tasks/{task_id}/start")
    def start_task(task_id: int) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        if ctx.runner.is_running(task_id):
            raise HTTPException(status_code=409, detail="任务正在执行中")
        ctx.runner.start_to_plan_gate(task_id)
        return {"ok": True}

    # ---------- 产品业务沟通（技术/业务分流 + 专项群/私聊 + 5分钟轮询回读） ----------
    @app.get("/api/dingtalk/users/search")
    def dingtalk_user_search(q: str = "") -> Dict[str, Any]:
        if not q.strip():
            return {"users": []}
        try:
            users = search_dingtalk_users(ctx.config, q.strip())
            return {"users": users}
        except ProductQAError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    @app.post("/api/tasks/{task_id}/product-qa/prepare")
    def prepare_product_qa(task_id: int) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        inq = ctx.runner.prepare_product_inquiry(task_id, only_if_biz_questions=False)
        if inq is None:
            raise HTTPException(status_code=400, detail="当前任务尚未初始化工作区或无方案")
        ctx.db.add_event(
            task_id,
            "PRODUCT_QA_PREPARED",
            f"已拆分技术问题({len(inq['tech_questions'])}项) / 业务问题({len(inq['biz_questions'])}项)，"
            f"产品={inq['product_name'] or '待手选'}（来源:{inq['product_source'] or '-'}），"
            f"测试={inq['tester_name'] or '无'}",
        )
        return {"inquiry": inq}

    @app.put("/api/tasks/{task_id}/product-qa")
    def update_product_qa(
        task_id: int, req: UpdateProductInquiryRequest
    ) -> Dict[str, Any]:
        inq = ctx.db.get_latest_inquiry(task_id)
        if not inq:
            inq = ctx.runner.prepare_product_inquiry(task_id, only_if_biz_questions=False)
        if not inq:
            raise HTTPException(status_code=404, detail="沟通单不存在")
        patch = req.model_dump(exclude_none=True)
        updated = ctx.db.update_inquiry(inq["id"], **patch)
        return {"inquiry": updated}

    @app.post("/api/tasks/{task_id}/product-qa/send")
    def send_product_qa(task_id: int, req: SendProductInquiryRequest) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        inq = ctx.db.get_latest_inquiry(task_id)
        if not inq:
            inq = ctx.runner.prepare_product_inquiry(task_id, only_if_biz_questions=False)
        if not inq:
            raise HTTPException(status_code=400, detail="请先生成产品沟通草稿")

        try:
            product_open_id = req.product_open_id.strip()
            product_name = req.product_name.strip()
            if not product_open_id or not product_name:
                uinfo = get_dingtalk_user_by_id(ctx.config, req.product_user_id)
                product_open_id = product_open_id or uinfo.get("open_id", "")
                product_name = product_name or uinfo.get("name", "")

            group_id = inq.get("group_id") or ""
            group_name = req.group_name.strip() or inq.get("group_name") or f"#{task['zentao_id']} {task['title'][:24]}"

            if req.channel == "group" and not group_id:
                me = get_self_dingtalk_info(ctx.config)
                members = [
                    me.get("user_id", ""),
                    req.product_user_id,
                    req.tester_user_id,
                    *(req.extra_member_ids or []),
                ]
                group_id = create_task_group(
                    ctx.config, group_name=group_name, member_user_ids=members
                )
                ctx.db.add_event(
                    task_id,
                    "PRODUCT_GROUP_CREATED",
                    f"已建立任务专项群「{group_name}」({group_id})，成员含产品 {product_name}"
                    + (f"、测试 {req.tester_name}" if req.tester_name else ""),
                )

            final_content = adapt_draft_content_for_channel(
                req.draft_content, req.channel
            )
            send_res = send_inquiry_message(
                ctx.config,
                channel=req.channel,
                group_id=group_id,
                product_user_id=req.product_user_id,
                product_open_id=product_open_id,
                title=req.draft_title,
                content=final_content,
            )
        except ProductQAError as exc:
            ctx.db.update_inquiry(inq["id"], error_message=str(exc)[:400])
            raise HTTPException(status_code=502, detail=str(exc)) from exc

        updated = ctx.db.update_inquiry(
            inq["id"],
            status="SENT_WAITING",
            channel=req.channel,
            product_user_id=req.product_user_id,
            product_open_id=product_open_id,
            product_name=product_name,
            product_source=req.product_source or inq.get("product_source") or "manual",
            tester_name=req.tester_name,
            tester_user_id=req.tester_user_id,
            group_id=group_id,
            group_name=group_name,
            extra_member_ids=req.extra_member_ids,
            draft_title=req.draft_title,
            draft_content=final_content,
            sent_msg_id=send_res.get("sent_msg_id", ""),
            sent_at=send_res.get("sent_at", ""),
            error_message="",
        )
        ch_desc = f"专项群「{group_name}」并 @{product_name}" if req.channel == "group" else f"钉钉私聊给 {product_name}"
        ctx.db.add_event(
            task_id,
            "PRODUCT_INQUIRY_SENT",
            f"已通过{ch_desc}发送业务确认清单，后台每 {ctx.config.product_qa.poll_interval_sec // 60} 分钟自动拉取回复",
        )
        return {"inquiry": updated}

    @app.post("/api/tasks/{task_id}/product-qa/poll")
    def poll_product_qa(task_id: int) -> Dict[str, Any]:
        inq = ctx.db.get_latest_inquiry(task_id)
        if not inq:
            raise HTTPException(status_code=404, detail="当前任务暂无产品沟通单")
        if inq["status"] not in ("SENT_WAITING", "REPLIED_DONE"):
            raise HTTPException(status_code=400, detail="沟通单尚未发送，无法拉取回复")
        try:
            return ctx.product_poller.poll_one(inq["id"])
        except ProductQAError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    @app.post("/api/tasks/{task_id}/product-qa/absorb")
    def absorb_product_replies(task_id: int, req: AbsorbProductReplyRequest) -> Dict[str, Any]:
        with planning_lock:
            return _absorb_product_replies(task_id, req)

    def _absorb_product_replies(
        task_id: int, req: AbsorbProductReplyRequest
    ) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        _check_spec_page(task, req)
        if ctx.runner.is_running(task_id):
            raise HTTPException(status_code=409, detail="任务正在运行中，请稍候")
        inq = ctx.db.get_latest_inquiry(task_id)
        if not inq:
            raise HTTPException(status_code=404, detail="当前任务暂无产品沟通单")

        pending = list(inq.get("pending_replies") or [])
        confirmed_all = list(inq.get("replies") or [])
        chosen: List[Dict[str, Any]] = []
        remaining_pending: List[Dict[str, Any]] = []

        if pending:
            wanted = set(req.reply_ids or [])
            for r in pending:
                if not wanted or r["id"] in wanted:
                    chosen.append(r)
                    confirmed_all.append(r)
                else:
                    remaining_pending.append(r)
        elif confirmed_all:
            chosen = confirmed_all

        if not chosen:
            raise HTTPException(status_code=400, detail="暂无可吸收的产品回复")

        merged_extra, valid_imgs = _merge_text_and_images(
            task,
            req.extra_note,
            req.images,
            default_text="请同时结合下方附带截图更新方案：",
        )
        resume_msg = format_replies_for_plan_resume(
            inquiry=inq, replies=chosen, extra_note=merged_extra
        )
        if openspec_flow.enabled(task):
            # 在改稿验证通过之前，旧方案不能用已经处理的回复直接批准。
            ctx.db.mutate_extra_context(task_id, lambda ex: ex.update(spec_pending_feedback=resume_msg))
        ctx.db.update_inquiry(
            inq["id"],
            status="REPLIED_DONE",
            replies=confirmed_all,
            pending_replies=remaining_pending,
        )
        ev_img_tag = f"（附 {len(valid_imgs)} 张图）" if valid_imgs else ""
        ctx.db.add_event(
            task_id,
            "PRODUCT_REPLY_ABSORBED",
            f"人工确认吸收 {len(chosen)} 条产品回复并触发原会话续聊更新方案{ev_img_tag}",
        )
        ctx.runner.chat_plan(task_id, message=resume_msg, fresh_session=False)
        return {"ok": True, "absorbed_count": len(chosen), "images": valid_imgs}

    # ---------- 任务图片附件（聊天截图上传与预览，复用 workspace/evidence） ----------
    _ALLOWED_IMG_EXTS = {".png", ".jpg", ".jpeg", ".webp", ".gif"}
    _MIME_TO_EXT = {
        "image/png": ".png",
        "image/jpeg": ".jpg",
        "image/jpg": ".jpg",
        "image/webp": ".webp",
        "image/gif": ".gif",
    }

    def _ensure_task_ws(task: Dict[str, Any]) -> TaskWorkspace:
        if task.get("workspace_dir"):
            return TaskWorkspace(
                ctx.config.paths.agent_workspace_root, task["workspace_dir"]
            )
        ws = TaskWorkspace.ensure(
            ctx.config.paths.agent_workspace_root,
            instance_id=task["id"] if openspec_flow.enabled(task) else None,
            item_type=task["item_type"],
            zentao_id=task["zentao_id"],
            title=task.get("title") or f"禅道 {task['zentao_id']}",
            project=task["project"],
            branch=task.get("branch_name") or "",
        )
        ctx.db.update_task(task["id"], workspace_dir=str(ws.dir))
        return ws

    def _merge_text_and_images(
        task: Dict[str, Any],
        base_text: str,
        image_names: Optional[List[str]],
        *,
        default_text: str = "",
    ) -> Tuple[str, List[str]]:
        """校验任务 evidence 目录中的图片文件名，并拼装 Markdown 缩略图 + 本地路径提示供 AI Read 查看。"""
        text = (base_text or "").strip()
        image_blocks: List[str] = []
        valid_img_names: List[str] = []
        if image_names:
            ws = _ensure_task_ws(task)
            tid = int(task["id"])
            for raw_name in image_names:
                safe_name = Path(str(raw_name)).name
                if (
                    safe_name == raw_name
                    and Path(safe_name).suffix.lower() in _ALLOWED_IMG_EXTS
                ):
                    fp = ws.resolve_attachment_path(safe_name)
                    if fp is not None and fp.is_file():
                        valid_img_names.append(safe_name)
                        image_blocks.append(
                            f"![{safe_name}](/api/tasks/{tid}/attachments/{safe_name})\n"
                            f"- 本地图片路径：`{fp}`"
                        )
        if not image_blocks:
            return text, valid_img_names
        merged = text or default_text
        block = (
            f"### 附带图片（共 {len(image_blocks)} 张，请使用 Read 工具查看本地图片路径中的截图内容）\n\n"
            + "\n\n".join(image_blocks)
        )
        merged = f"{merged}\n\n{block}" if merged else block
        return merged, valid_img_names

    @app.post("/api/tasks/{task_id}/attachments")
    def upload_task_attachment(
        task_id: int, req: UploadAttachmentRequest
    ) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")

        raw_str = (req.data_url or "").strip()
        ext = Path(req.filename or "screenshot.png").suffix.lower()
        b64_payload = raw_str
        m = re.match(r"^data:([^;]+);base64,(.*)$", raw_str, re.DOTALL | re.IGNORECASE)
        if m:
            mime = m.group(1).strip().lower()
            b64_payload = m.group(2).strip()
            if mime in _MIME_TO_EXT:
                ext = _MIME_TO_EXT[mime]
            elif not mime.startswith("image/"):
                raise HTTPException(status_code=400, detail=f"仅支持图片上传，当前类型: {mime}")
        if ext not in _ALLOWED_IMG_EXTS:
            ext = ".png"

        try:
            data = base64.b64decode(b64_payload, validate=False)
        except Exception as exc:
            raise HTTPException(status_code=400, detail=f"图片 Base64 解码失败: {exc}") from exc
        if not data:
            raise HTTPException(status_code=400, detail="上传的图片内容为空")
        if len(data) > 10 * 1024 * 1024:
            raise HTTPException(status_code=400, detail="单张图片不能超过 10MB")

        ws = _ensure_task_ws(task)
        ts = datetime.now().strftime("%Y%m%d-%H%M%S")
        fname = f"chat-{ts}-{uuid.uuid4().hex[:6]}{ext}"
        dest = ws.chat_uploads_dir / fname
        dest.write_bytes(data)
        return {
            "filename": fname,
            "path": str(dest),
            "url": f"/api/tasks/{task_id}/attachments/{fname}",
            "size": len(data),
        }

    @app.get("/api/tasks/{task_id}/attachments/{filename}")
    def get_task_attachment(task_id: int, filename: str) -> FileResponse:
        task = ctx.db.get_task(task_id)
        if not task or not task.get("workspace_dir"):
            raise HTTPException(status_code=404, detail="任务或工作区不存在")
        safe_name = Path(filename).name
        if (
            safe_name != filename
            or ".." in filename
            or Path(safe_name).suffix.lower() not in _ALLOWED_IMG_EXTS
        ):
            raise HTTPException(status_code=400, detail="非法图片文件名")
        ws = TaskWorkspace(
            ctx.config.paths.agent_workspace_root, task["workspace_dir"]
        )
        target = ws.resolve_attachment_path(safe_name)
        if target is None or not target.is_file():
            raise HTTPException(status_code=404, detail="图片不存在")
        return FileResponse(str(target))

    # ---------- 实景证据图浏览（支持 dt40/dt50 等子目录）与 PDA 按需实时看屏 ----------
    _ADB_SERIAL_RE = re.compile(r"^[A-Za-z0-9._:-]{2,64}$")
    _adb_screen_lock = threading.Lock()
    _adb_screen_cache: Dict[str, Tuple[float, bytes]] = {}

    def _find_adb_bin() -> Optional[str]:
        candidates = [
            Path.home() / ".local" / "bin" / "dt50-adb",
            Path.home() / ".local" / "share" / "android-sdk" / "platform-tools" / "adb",
        ]
        for c in candidates:
            if c.is_file() and os.access(c, os.X_OK):
                return str(c)
        return shutil.which("adb")

    @app.get("/api/tasks/{task_id}/evidence")
    def list_task_evidence_images(task_id: int, limit: int = 30) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task or not task.get("workspace_dir"):
            return {"items": []}
        ws = TaskWorkspace(
            ctx.config.paths.agent_workspace_root, task["workspace_dir"]
        )
        root = ws.evidence_dir
        if not root.is_dir():
            return {"items": []}
        found: List[Tuple[float, Dict[str, Any]]] = []
        root_resolved = root.resolve()
        for fp in root.rglob("*"):
            if not fp.is_file():
                continue
            if fp.suffix.lower() not in _ALLOWED_IMG_EXTS:
                continue
            try:
                rel = fp.resolve().relative_to(root_resolved)
            except Exception:
                continue
            if any(part.startswith(".") for part in rel.parts):
                continue
            if is_chat_upload_filename(fp.name):
                continue
            rel_posix = rel.as_posix()
            st = fp.stat()
            group = rel.parts[0] if len(rel.parts) > 1 else "root"
            found.append(
                (
                    st.st_mtime,
                    {
                        "rel_path": rel_posix,
                        "name": fp.name,
                        "group": group,
                        "mtime": int(st.st_mtime),
                        "size": st.st_size,
                        "url": f"/api/tasks/{task_id}/evidence/file?path={quote(rel_posix)}",
                    },
                )
            )
        found.sort(key=lambda x: x[0], reverse=True)
        capped = max(1, min(int(limit or 30), 60))
        return {"items": [item for _, item in found[:capped]]}

    @app.get("/api/tasks/{task_id}/service-logs")
    def get_task_service_logs(
        task_id: int, file: str = "", tail: int = 100
    ) -> Dict[str, Any]:
        """只读拉取 trade-cloud-local.sh 写入的打包/本地服务日志尾部（默认只读最新 64KB，防大文件阻塞）。"""
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        zid = str(task.get("zentao_id") or "").strip()
        if not zid or not re.fullmatch(r"[A-Za-z0-9_-]+", zid):
            return {"exists": False, "dir": "", "files": [], "selected": "", "content": "", "tail_cmd": ""}
        root = Path(os.path.expanduser(ctx.config.paths.service_log_root or "/mnt/d/agent/logs/trade-cloud")).resolve()
        task_dir = (root / f"task-{zid}").resolve()
        try:
            task_dir.relative_to(root)
        except ValueError:
            raise HTTPException(status_code=400, detail="非法日志目录路径")
        if not task_dir.is_dir():
            return {"exists": False, "dir": str(task_dir), "files": [], "selected": "", "content": "", "tail_cmd": ""}

        entries: List[Tuple[float, Dict[str, Any]]] = []
        for fp in task_dir.iterdir():
            if not fp.is_file() or fp.suffix.lower() != ".log":
                continue
            try:
                st = fp.stat()
            except OSError:
                continue
            entries.append(
                (
                    st.st_mtime,
                    {
                        "name": fp.name,
                        "size_bytes": int(st.st_size),
                        "mtime": int(st.st_mtime),
                        "mtime_str": datetime.fromtimestamp(st.st_mtime).strftime("%Y-%m-%d %H:%M:%S"),
                    },
                )
            )
        entries.sort(key=lambda x: x[0], reverse=True)
        files = [item for _, item in entries]
        if not files:
            return {"exists": True, "dir": str(task_dir), "files": [], "selected": "", "content": "", "tail_cmd": ""}

        req_name = str(file or "").strip()
        if req_name:
            if "/" in req_name or "\\" in req_name or ".." in req_name or not req_name.lower().endswith(".log"):
                raise HTTPException(status_code=400, detail="非法日志文件名")
            chosen_meta = next((f for f in files if f["name"] == req_name), None)
            if chosen_meta is None:
                chosen_meta = files[0]
        else:
            chosen_meta = files[0]

        target = (task_dir / chosen_meta["name"]).resolve()
        try:
            target.relative_to(task_dir)
        except ValueError:
            raise HTTPException(status_code=400, detail="非法日志文件路径")

        max_lines = max(20, min(int(tail or 100), 400))
        max_bytes = 65536
        content = ""
        try:
            with target.open("rb") as fh:
                fh.seek(0, os.SEEK_END)
                size = fh.tell()
                read_len = min(size, max_bytes)
                if read_len > 0:
                    fh.seek(size - read_len, os.SEEK_SET)
                    raw = fh.read(read_len)
                    text = raw.decode("utf-8", errors="replace")
                    lines = text.splitlines()
                    if read_len < size and lines:
                        lines = lines[1:]
                    content = "\n".join(lines[-max_lines:])
        except OSError as exc:
            content = f"读取日志失败: {exc}"

        return {
            "exists": True,
            "dir": str(task_dir),
            "files": files[:30],
            "selected": chosen_meta["name"],
            "size_bytes": chosen_meta["size_bytes"],
            "mtime_str": chosen_meta["mtime_str"],
            "log_path": str(target),
            "tail_cmd": f"tail -f {target}",
            "content": content,
        }

    @app.get("/api/tasks/{task_id}/evidence/file")
    def get_task_evidence_file(task_id: int, path: str) -> FileResponse:
        task = ctx.db.get_task(task_id)
        if not task or not task.get("workspace_dir"):
            raise HTTPException(status_code=404, detail="任务或工作区不存在")
        ws = TaskWorkspace(
            ctx.config.paths.agent_workspace_root, task["workspace_dir"]
        )
        root_resolved = ws.evidence_dir.resolve()
        if not path or ".." in Path(path).parts or path.startswith("/"):
            raise HTTPException(status_code=400, detail="非法证据路径")
        target = (root_resolved / path).resolve()
        try:
            target.relative_to(root_resolved)
        except ValueError:
            raise HTTPException(status_code=400, detail="路径越界")
        if target.suffix.lower() not in _ALLOWED_IMG_EXTS or not target.is_file():
            raise HTTPException(status_code=404, detail="证据图片不存在")
        return FileResponse(str(target), headers={"Cache-Control": "no-cache"})

    @app.get("/api/live/adb/devices")
    def list_live_adb_devices() -> Dict[str, Any]:
        adb_bin = _find_adb_bin()
        if not adb_bin:
            return {"available": False, "adb_bin": "", "devices": [], "error": "本机未找到 adb / dt50-adb"}
        try:
            proc = subprocess.run(
                [adb_bin, "devices", "-l"],
                capture_output=True,
                text=True,
                timeout=5,
            )
        except Exception as e:
            return {"available": True, "adb_bin": adb_bin, "devices": [], "error": str(e)}
        devices: List[Dict[str, str]] = []
        for raw in (proc.stdout or "").splitlines():
            ln = raw.strip()
            if not ln or ln.startswith("List of devices") or ln.startswith("*"):
                continue
            parts = ln.split()
            if len(parts) < 2:
                continue
            serial, st = parts[0], parts[1]
            meta: Dict[str, str] = {}
            for tok in parts[2:]:
                if ":" in tok:
                    k, v = tok.split(":", 1)
                    meta[k] = v
            devices.append(
                {
                    "serial": serial,
                    "state": st,
                    "model": meta.get("model") or meta.get("device") or serial,
                    "product": meta.get("product") or "",
                }
            )
        return {"available": True, "adb_bin": adb_bin, "devices": devices, "error": ""}

    @app.get("/api/live/adb/screen")
    def get_live_adb_screen(serial: str) -> Response:
        if not _ADB_SERIAL_RE.match(serial or ""):
            raise HTTPException(status_code=400, detail="非法设备序列号")
        adb_bin = _find_adb_bin()
        if not adb_bin:
            raise HTTPException(status_code=503, detail="本机未找到 adb / dt50-adb")
        now = time.monotonic()
        with _adb_screen_lock:
            cached = _adb_screen_cache.get(serial)
            if cached and (now - cached[0]) < 0.8:
                return Response(
                    content=cached[1],
                    media_type="image/png",
                    headers={"Cache-Control": "no-store"},
                )
            try:
                proc = subprocess.run(
                    [adb_bin, "-s", serial, "exec-out", "screencap", "-p"],
                    capture_output=True,
                    timeout=8,
                )
            except subprocess.TimeoutExpired:
                raise HTTPException(status_code=504, detail=f"读取设备 {serial} 截屏超时")
            except Exception as e:
                raise HTTPException(status_code=500, detail=f"读取设备截屏失败: {e}")
            png = proc.stdout or b""
            if proc.returncode != 0 or not png.startswith(b"\x89PNG\r\n\x1a\n"):
                err = (proc.stderr or b"").decode("utf-8", errors="ignore").strip()[:160]
                raise HTTPException(
                    status_code=502,
                    detail=f"设备 {serial} 截屏失败（可能未连接或已息屏）{': ' + err if err else ''}",
                )
            _adb_screen_cache[serial] = (time.monotonic(), png)
        return Response(
            content=png,
            media_type="image/png",
            headers={"Cache-Control": "no-store"},
        )

    @app.get("/api/tasks/{task_id}/docs/{kind}", response_class=HTMLResponse)
    def view_task_doc_page(task_id: int, kind: str, raw: bool = False) -> Any:
        """极简全屏 Markdown 纯阅读页（供钉钉机器人卡片一键点开阅读带表格/目录的完整文档）。"""
        task = ctx.db.get_task(task_id)
        if not task or not task.get("workspace_dir"):
            raise HTTPException(status_code=404, detail="任务或工作区不存在")
        ws = TaskWorkspace(
            ctx.config.paths.agent_workspace_root, task["workspace_dir"]
        )
        doc_map = {
            "requirement": (ws.requirement_path, "需求解读与流程图 (requirement.md)"),
            "plan": (ws.plan_path, "实施方案 (plan.md)"),
            "plan_review": (ws.plan_review_path, "方案复核记录 (plan-review.md)"),
            "review": (ws.review_report_path, "独立代码审查 (code-review.md)"),
            "acceptance": (ws.acceptance_path, "公共测试环境验收报告"),
            "selftest": (ws.selftest_report_path, "本地自测报告 (selftest-report.md)"),
            "selftest_data": (ws.selftest_data_path, "测试数据准备清单 (selftest-data.md)"),
            "build_test": (ws.build_test_report_path, "构建与单测报告 (build-test-report.md)"),
            "implement": (ws.implement_report_path, "编码实现报告 (implement-report.md)"),
            "mr_draft": (ws.mr_draft_md_path, "MR 交付草稿 (mr-draft.md)"),
            "mr_triage": (ws.mr_triage_path, "MR 评审核实报告 (mr-triage.md)"),
            "master_release": (ws.master_release_md_path, "11.上线与 ODC 工单报告 (master-release.md)"),
            "zentao": (ws.zentao_md_path, "禅道原文 (zentao.md)"),
        }
        entry = doc_map.get(kind)
        if not entry:
            raise HTTPException(status_code=404, detail=f"不支持的文档类型: {kind}")
        doc_path, doc_label = entry
        content = (ws.valid_selftest_data() if kind == "selftest_data" else ws.read_text(doc_path)).strip()
        if kind == "zentao" and "[图片:" in content:
            hydrated_doc = hydrate_zentao_markdown_images(
                content,
                task_id=task_id,
                workspace=ws,
                zentao_api_script=ctx.config.paths.zentao_api_script,
            )
            if hydrated_doc != content:
                content = hydrated_doc
                if doc_path.exists() and not openspec_flow.enabled(task):
                    ws.write_text(doc_path, hydrated_doc + "\n", stamp_updated_at=False)
        if kind == "mr_draft" and not content and ws.mr_draft_json_path.exists():
            content = ws.render_mr_draft_markdown().strip()
        if raw:
            return PlainTextResponse(content or "(暂无内容)", media_type="text/markdown; charset=utf-8")

        page_title = f"#{task['zentao_id']} {doc_label}"
        escaped_title = html_lib.escape(page_title)
        escaped_task_title = html_lib.escape(task.get("title") or "")
        safe_md_json = json.dumps(content or "（暂无文档内容）", ensure_ascii=False).replace("</", "<\\/")
        nav_links = []
        for k, (p, lbl) in doc_map.items():
            if p.exists() and ws.read_text(p).strip():
                cls = "nav-pill active" if k == kind else "nav-pill"
                short_lbl = lbl.split(" (")[0]
                nav_links.append(
                    f'<a class="{cls}" href="/api/tasks/{task_id}/docs/{k}">{html_lib.escape(short_lbl)}</a>'
                )
        nav_html = "".join(nav_links)

        html_doc = f"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>{escaped_title}</title>
  <style>
    :root {{ --bg:#f8fafc; --card:#fff; --text:#0f172a; --muted:#64748b; --border:#e2e8f0; --primary:#2563eb; }}
    * {{ box-sizing:border-box; }}
    body {{ margin:0; background:var(--bg); color:var(--text); font-family:-apple-system,BlinkMacSystemFont,"Segoe UI","PingFang SC","Microsoft YaHei",sans-serif; line-height:1.68; }}
    .topbar {{ position:sticky; top:0; z-index:10; background:rgba(255,255,255,.94); backdrop-filter:blur(8px); border-bottom:1px solid var(--border); padding:10px 20px; display:flex; align-items:center; justify-content:space-between; gap:12px; flex-wrap:wrap; }}
    .topbar-left {{ display:flex; align-items:center; gap:10px; min-width:0; flex-wrap:wrap; }}
    .doc-badge {{ background:#eff6ff; color:#1d4ed8; border:1px solid #bfdbfe; border-radius:99px; padding:2px 10px; font-size:12px; font-weight:600; white-space:nowrap; }}
    .task-name {{ font-size:14px; font-weight:600; color:var(--text); }}
    .topbar-actions {{ display:flex; align-items:center; gap:8px; flex-wrap:wrap; }}
    .btn {{ border:1px solid var(--border); background:#fff; color:var(--text); border-radius:6px; padding:5px 11px; font-size:12.5px; cursor:pointer; text-decoration:none; }}
    .btn:hover {{ border-color:var(--primary); color:var(--primary); }}
    .nav-bar {{ max-width:960px; margin:14px auto 0; padding:0 16px; display:flex; gap:6px; flex-wrap:wrap; }}
    .nav-pill {{ padding:4px 11px; border-radius:99px; border:1px solid var(--border); background:#fff; color:#475569; font-size:12.5px; text-decoration:none; }}
    .nav-pill.active {{ background:var(--primary); border-color:var(--primary); color:#fff; font-weight:600; }}
    .reader {{ max-width:960px; margin:12px auto 40px; padding:26px 32px; background:var(--card); border:1px solid var(--border); border-radius:12px; box-shadow:0 1px 3px rgba(15,23,42,.04); }}
    .reader h1 {{ font-size:22px; margin-top:0; border-bottom:1px solid var(--border); padding-bottom:10px; }}
    .reader h2 {{ font-size:18px; margin-top:26px; border-bottom:1px solid #f1f5f9; padding-bottom:6px; }}
    .reader h3 {{ font-size:15.5px; margin-top:18px; }}
    .reader table {{ width:100%; border-collapse:collapse; margin:14px 0; font-size:13.5px; display:block; overflow-x:auto; }}
    .reader th, .reader td {{ border:1px solid var(--border); padding:7px 10px; text-align:left; vertical-align:top; }}
    .reader th {{ background:#f8fafc; font-weight:600; }}
    .reader pre {{ background:#0f172a; color:#e2e8f0; padding:12px 14px; border-radius:8px; overflow-x:auto; font-size:12.5px; line-height:1.55; }}
    .reader code {{ background:#f1f5f9; padding:1px 5px; border-radius:4px; font-size:.9em; }}
    .reader pre code {{ background:transparent; padding:0; }}
    .reader blockquote {{ margin:10px 0; padding:6px 14px; border-left:3px solid #94a3b8; background:#f8fafc; color:#475569; }}
    .reader img {{ max-width:100%; border-radius:6px; border:1px solid var(--border); cursor:zoom-in; transition:border-color .15s, box-shadow .15s; }}
    .reader img:hover {{ border-color:var(--primary); box-shadow:0 2px 10px rgba(37,99,235,.14); }}
    .lb {{ position:fixed; inset:0; z-index:999; background:rgba(15,23,42,.86); display:none; flex-direction:column; align-items:center; justify-content:center; padding:20px; }}
    .lb.open {{ display:flex; }}
    .lb-bar {{ position:fixed; top:14px; right:18px; display:flex; gap:8px; }}
    .lb-btn {{ background:rgba(255,255,255,.14); color:#fff; border:1px solid rgba(255,255,255,.28); border-radius:6px; padding:5px 12px; font-size:12.5px; cursor:pointer; text-decoration:none; }}
    .lb-btn:hover {{ background:rgba(255,255,255,.25); }}
    .lb img {{ max-width:94vw; max-height:86vh; object-fit:contain; border-radius:6px; background:#fff; box-shadow:0 16px 48px rgba(0,0,0,.45); }}
    .mermaid-box {{ margin:16px 0; padding:16px; border:1px solid var(--border); border-radius:10px; background:#fcfdff; overflow-x:auto; text-align:center; }}
    .mermaid-box svg {{ max-width:100%; height:auto; }}
    @media (max-width:680px) {{ .reader {{ margin:10px; padding:18px 16px; }} }}
  </style>
</head>
<body>
  <div class="topbar">
    <div class="topbar-left">
      <span class="doc-badge">{escaped_title}</span>
      <span class="task-name">{escaped_task_title}</span>
    </div>
    <div class="topbar-actions">
      <button class="btn" onclick="copyRaw()">复制原文</button>
      <a class="btn" href="/api/tasks/{task_id}/docs/{kind}?raw=1" target="_blank">原始 MD</a>
      <a class="btn" href="/#task-{task_id}">打开控制台</a>
    </div>
  </div>
  <div class="nav-bar">{nav_html}</div>
  <article class="reader" id="docContent">渲染中...</article>
  <div class="lb" id="docLb" onclick="closeLb()">
    <div class="lb-bar" onclick="event.stopPropagation()">
      <a class="lb-btn" id="docLbLink" href="#" target="_blank">新标签页打开原图 ↗</a>
      <button class="lb-btn" type="button" onclick="closeLb()">✕ 关闭 (Esc)</button>
    </div>
    <img id="docLbImg" src="" alt="" onclick="event.stopPropagation()" />
  </div>
  <script src="/static/vendor/marked.min.js"></script>
  <script src="/static/vendor/purify.min.js"></script>
  <script src="/static/vendor/mermaid.min.js"></script>
  <script>
    const RAW_MD = {safe_md_json};
    marked.setOptions({{ gfm: true, breaks: true }});
    const rootEl = document.getElementById('docContent');
    rootEl.innerHTML = DOMPurify.sanitize(marked.parse(RAW_MD));
    if (window.mermaid) {{
      mermaid.initialize({{ startOnLoad: false, theme: 'default', securityLevel: 'strict', flowchart: {{ useMaxWidth: true, htmlLabels: true }} }});
      rootEl.querySelectorAll('pre > code.language-mermaid').forEach(async (codeEl, idx) => {{
        const pre = codeEl.parentElement;
        const src = (codeEl.textContent || '').trim();
        if (!src || !pre) return;
        const wrap = document.createElement('div');
        wrap.className = 'mermaid-box';
        try {{
          const res = await mermaid.render('doc_mmd_' + idx + '_' + Date.now(), src);
          wrap.innerHTML = res.svg;
          pre.replaceWith(wrap);
        }} catch (_) {{}}
      }});
    }}
    function closeLb() {{ document.getElementById('docLb').classList.remove('open'); }}
    rootEl.addEventListener('click', (e) => {{
      if (e.target && e.target.tagName === 'IMG' && e.target.src) {{
        document.getElementById('docLbImg').src = e.target.src;
        document.getElementById('docLbLink').href = e.target.src;
        document.getElementById('docLb').classList.add('open');
      }}
    }});
    document.addEventListener('keydown', (e) => {{ if (e.key === 'Escape') closeLb(); }});
    async function copyRaw() {{
      try {{ await navigator.clipboard.writeText(RAW_MD); alert('已复制完整 Markdown 原文'); }}
      catch (_) {{ alert('复制失败，请点“原始 MD”查看'); }}
    }}
  </script>
</body>
</html>"""
        return HTMLResponse(content=html_doc)

    # ---------- 闸门 A：方案多轮续聊与批准 ----------
    # 校验页面版本、保存审批和提交后台任务在同一临界区，防止重复点击与并发改稿。
    planning_lock = threading.Lock()

    def _check_spec_page(task, req):
        if not openspec_flow.enabled(task):
            return
        if (task["status"] != "WAIT_PLAN_APPROVAL" or not req.spec_version
                or req.spec_version != openspec_flow.current(task).get("version")
                or task["extra_context"].get("approved_spec")):
            raise HTTPException(409, "OpenSpec 版本已变更，请刷新后核对")
        if getattr(req, "plan_content", None) is not None:
            raise HTTPException(409, "OpenSpec 阅读稿不可直接修改，请使用「更新方案」")

    @app.post("/api/tasks/{task_id}/chat-plan")
    def chat_plan(task_id: int, req: ChatPlanRequest) -> Dict[str, Any]:
        with planning_lock:
            return _chat_plan(task_id, req)

    def _chat_plan(task_id: int, req: ChatPlanRequest) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        _check_spec_page(task, req)
        if ctx.runner.is_running(task_id):
            raise HTTPException(status_code=409, detail="任务正在执行中")

        base_msg = (req.message or "").strip()
        final_message, valid_img_names = _merge_text_and_images(
            task,
            base_msg,
            req.images,
            default_text="请查看下方附带的截图并结合当前方案分析更新：",
        )
        if not final_message:
            raise HTTPException(status_code=400, detail="请输入文字内容或附加至少一张图片")

        ev_img_tag = f"（附 {len(valid_img_names)} 张图）" if valid_img_names else ""
        ctx.db.add_event(
            task_id,
            "PLAN_CHAT",
            f"方案多轮续聊（{'新会话' if req.fresh_session else '续聊原会话'}）{ev_img_tag}：{(base_msg or '查看附带截图')[:200]}",
        )
        ctx.runner.chat_plan(
            task_id, message=final_message, fresh_session=req.fresh_session,
            **({"question": req.action == "ask"} if openspec_flow.enabled(task) else {}),
        )
        return {"ok": True, "images": valid_img_names}

    @app.post("/api/tasks/{task_id}/review-plan")
    def review_plan_api(task_id: int, req: PlanReviewRequest) -> Dict[str, Any]:
        with planning_lock:
            return _review_plan_api(task_id, req)

    def _review_plan_api(task_id: int, req: PlanReviewRequest) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        _check_spec_page(task, req)
        if ctx.runner.is_running(task_id):
            raise HTTPException(status_code=409, detail="任务正在执行中")
        if task.get("status") != TaskStatus.WAIT_PLAN_APPROVAL.value or not task.get("workspace_dir"):
            raise HTTPException(status_code=409, detail="只有等待批准的方案可以复核")
        author = ctx.runner.resolve_stage_engine(task, "analyze").engine
        if not plan_review.pick_reviewers(ctx.config, author):
            raise HTTPException(status_code=400, detail="未配置复核引擎，请在 config.yaml 的 plan_review.reviewers 填写")
        ws = TaskWorkspace(ctx.config.paths.agent_workspace_root, task["workspace_dir"])
        if req.plan_content and req.plan_content.strip():
            requirement_sync.save_plan(ctx.db, task_id, ws, req.plan_content, "复核前手工")
        if not ws.read_text(ws.plan_path).strip():
            raise HTTPException(status_code=409, detail="还没有方案可以复核")
        ctx.runner.review_plan(task_id)
        return {"ok": True}

    @app.post("/api/tasks/{task_id}/clarify")
    def clarify_requirement_api(
        task_id: int, req: ClarifyRequirementRequest
    ) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        if openspec_flow.enabled(task):
            raise HTTPException(409, "OpenSpec 需求与方案同步生成，请使用「更新方案」")
        if ctx.runner.is_running(task_id):
            raise HTTPException(status_code=409, detail="任务正在执行中")

        base_fb = (req.feedback or "").strip()
        final_fb, valid_img_names = _merge_text_and_images(
            task,
            base_fb,
            req.images,
            default_text="请结合下方附带的截图重新梳理大白话需求解读与业务流程图：",
        )
        img_tag = f"（附 {len(valid_img_names)} 张图）" if valid_img_names else ""
        mode_tag = "并同步重跑方案分析" if req.also_reanalyze else "（只读刷新 requirement.md）"
        ctx.db.add_event(
            task_id,
            "CLARIFY_TRIGGERED",
            f"触发需求解读与流程图生成{mode_tag}{img_tag}"
            + (f"：{base_fb[:160]}" if base_fb else ""),
        )
        ctx.runner.clarify_requirement(
            task_id,
            feedback=final_fb,
            also_reanalyze=req.also_reanalyze,
            fresh_session=req.fresh_session,
        )
        return {"ok": True, "images": valid_img_names}

    @app.get("/api/tasks/{task_id}/requirement-sync/history")
    def requirement_history(task_id: int) -> Dict[str, Any]:
        rows = ctx.db.list_events(task_id, limit=-1, types=requirement_sync.HISTORY_EVENTS)
        return {"history": [
            {"time": row["created_at"], "message": row["message"],
             "diff": row["payload"].get("diff", ""),
             "instructions": row["payload"].get("instructions", "")
             if row["event_type"] == "REQUIREMENT_SYNC_STARTED" else ""}
            for row in rows
        ]}

    @app.post("/api/tasks/{task_id}/requirement-sync")
    def sync_requirement_api(
        task_id: int, req: SyncRequirementRequest = SyncRequirementRequest()
    ) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task or not task.get("workspace_dir"):
            raise HTTPException(status_code=404, detail="任务或工作区不存在")
        if openspec_flow.enabled(task):
            raise HTTPException(409, "OpenSpec 需求与方案同步生成，请使用「更新方案」")
        if ctx.runner.is_running(task_id):
            raise HTTPException(status_code=409, detail="任务正在执行中")
        ws = TaskWorkspace(ctx.config.paths.agent_workspace_root, task["workspace_dir"])
        saved = ws.read_text(ws.plan_path)
        info = requirement_sync.status(ctx.db, task_id, saved)
        if req.plan_hash and req.plan_hash != info["plan_hash"]:
            raise HTTPException(status_code=409, detail="方案已变化，请刷新后重试")
        if req.plan_content is not None:
            if task["status"] != TaskStatus.WAIT_PLAN_APPROVAL.value or not req.plan_hash:
                raise HTTPException(status_code=409, detail="只能在待审批时保存当前版本的方案草稿")
            if not requirement_sync.body(req.plan_content):
                raise HTTPException(status_code=400, detail="方案正文不能为空")
            info["pending"] = requirement_sync.version(req.plan_content, info["instructions"]) != info["synced"]
        if req.check_only:
            return {"pending": info["pending"]}
        if not info["pending"]:
            raise HTTPException(status_code=409, detail="没有待同步的方案变更")
        try:
            ctx.runner.sync_requirement(task_id, draft=req.plan_content, expected=info["plan_hash"])
        except RuntimeError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        return {"ok": True}

    @app.put("/api/tasks/{task_id}/requirement")
    def save_requirement_doc(
        task_id: int, req: UpdateRequirementRequest
    ) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task or not task.get("workspace_dir"):
            raise HTTPException(status_code=404, detail="任务或工作区不存在")
        if openspec_flow.enabled(task):
            raise HTTPException(409, "OpenSpec 需求与方案同步生成，请使用「更新方案」")
        ws = TaskWorkspace(
            ctx.config.paths.agent_workspace_root, task["workspace_dir"]
        )
        if ctx.runner.is_running(task_id):
            raise HTTPException(status_code=409, detail="任务正在执行中，暂不能覆盖需求解读")
        old = ws.read_text(ws.requirement_path)
        ws.write_text(ws.requirement_path, (req.content or "").rstrip() + "\n")
        ctx.db.add_event(task_id, "REQUIREMENT_EDITED", "手工修订并保存了 docs/requirement.md",
                         {"diff": requirement_sync.changes(old, req.content)})
        return {"ok": True}

    @app.post("/api/tasks/{task_id}/approve-plan")
    def approve_plan(task_id: int, req: ApprovePlanRequest) -> Dict[str, Any]:
        with planning_lock:
            return _approve_plan(task_id, req)

    def _approve_plan(task_id: int, req: ApprovePlanRequest) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        if ctx.runner.is_running(task_id):
            raise HTTPException(status_code=409, detail="任务正在执行中")
        if task["status"] not in (
            TaskStatus.WAIT_PLAN_APPROVAL.value,
            TaskStatus.FAILED.value,
        ):
            raise HTTPException(
                status_code=409,
                detail=f"当前状态 {task['status']} 不在待审批方案阶段",
            )

        if openspec_flow.enabled(task):
            try:
                ws = _ensure_task_ws(task)
                openspec_flow.approve(ctx.db, task, ws, req)
                for name in (req.preferred_slots or {}).values():
                    slot = ctx.db.get_repo_slot(name) if name else None
                    if name and (not slot or slot["project"] != task["project"]):
                        raise ValueError("所选槽位不属于当前项目")
            except (ValueError, OSError, subprocess.SubprocessError) as exc:
                raise HTTPException(409, str(exc)) from exc

        ext_whitelist = (req.external_api_whitelist or "").strip()
        if req.allow_external_api and not ext_whitelist:
            raise HTTPException(
                status_code=400,
                detail="开启外部三方 API 授权时，必须填写明确允许的外部接口/业务动作白名单范围",
            )
        if not req.allow_external_api and not req.deny_external_api and task.get("workspace_dir"):
            plan = req.plan_content
            if plan is None:
                ws = TaskWorkspace(ctx.config.paths.agent_workspace_root, task["workspace_dir"])
                plan = ws.read_text(ws.plan_path)
            if notes := rework.external_api_notes(plan):
                raise HTTPException(
                    status_code=409,
                    detail="方案标注涉及外部 API，但本次未勾选授权，相关场景会被跳过：\n" + "\n".join(f"- {n}" for n in notes),
                )

        updates: Dict[str, Any] = {}
        if req.selftest_mode is not None:
            if req.selftest_mode.value == "unit_only" and (blocker := unit_only_blocker(task)):
                raise HTTPException(status_code=409, detail=blocker)
            updates["selftest_mode"] = req.selftest_mode.value
        if req.test_command is not None:
            updates["test_command"] = req.test_command.strip()
        if req.implement_engine is not None or req.implement_model is not None:
            eng_ov, smap_new, eng_changes = _apply_stage_engine_overrides(
                task,
                {
                    "implement": {
                        k: v
                        for k, v in {
                            "engine": req.implement_engine,
                            "model": req.implement_model,
                        }.items()
                        if v is not None
                    }
                },
            )
            updates["engine_overrides"] = _prune_default_stage_overrides(eng_ov)
            updates["session_map"] = smap_new
            if eng_changes:
                ctx.db.add_event(task_id, "ENGINE_CHANGED", f"批准方案时切换引擎：{'，'.join(eng_changes)}")
        known_projs = known_project_names(ctx.config)
        chosen_targets: Optional[List[str]] = None
        if req.target_projects is not None:
            chosen_targets = normalize_project_list(req.target_projects, known_projs)
            if not chosen_targets:
                raise HTTPException(
                    status_code=400,
                    detail="请至少选择 1 个需要修改的目标仓库项目",
                )
            updates["project"] = chosen_targets[0]

        if updates and not openspec_flow.enabled(task):
            ctx.db.update_task(task_id, **updates)

        def _sync_ext_api_policy(extra: Dict[str, Any]) -> None:
            if openspec_flow.enabled(task):
                extra["approved_spec"] = req.spec_version
            extra["test_schema_ready"] = req.test_schema_ready
            extra["allow_external_api"] = bool(req.allow_external_api)
            extra["external_api_whitelist"] = (
                ext_whitelist if req.allow_external_api else ""
            )
            if chosen_targets is not None:
                extra["target_projects"] = chosen_targets
            if req.preferred_slots is not None:
                clean_prefs = {
                    str(k).strip(): str(v).strip()
                    for k, v in req.preferred_slots.items()
                    if str(k).strip() and str(v).strip()
                }
                extra["preferred_slots"] = clean_prefs

        if openspec_flow.enabled(task):
            extra = dict(task["extra_context"])
            _sync_ext_api_policy(extra)
            extra.update(validation_cases=rework.plan_cases(ws.read_text(ws.plan_path)),
                         approval_notes="", retest={}, accepted_skips=[], pending_case_changes=[], revision_required=[])
            if not ctx.db.freeze_spec_approval(task, extra, updates):
                raise HTTPException(409, "方案或审批选项已变化，请刷新核对")
        else:
            ctx.db.mutate_extra_context(task_id, _sync_ext_api_policy)

        if not openspec_flow.enabled(task) and req.plan_content is not None and task.get("workspace_dir"):
            ws = TaskWorkspace(
                ctx.config.paths.agent_workspace_root, task["workspace_dir"]
            )
            requirement_sync.save_plan(ctx.db, task_id, ws, req.plan_content, "批准时手工")

        merged_extra, valid_imgs = _merge_text_and_images(
            task,
            req.extra_instructions,
            req.images,
            default_text="请参考下方附带截图按方案编码实现：",
        )
        ev_img_tag = f"，附 {len(valid_imgs)} 张图" if valid_imgs else ""
        ext_api_tag = (
            f"，⚠️ 显式允许外部API白名单={ext_whitelist}"
            if req.allow_external_api
            else "，外部API=严禁"
        )
        ctx.db.add_event(
            task_id,
            "PLAN_APPROVED",
            f"人工批准方案（闸门 A 通过，自测模式={req.selftest_mode.value if req.selftest_mode else task.get('selftest_mode')}{ext_api_tag}{ev_img_tag}）",
            {
                **({"spec_version": req.spec_version} if openspec_flow.enabled(task) else {}),
                "extra_instructions": merged_extra,
                "images": valid_imgs,
                "test_schema_ready": req.test_schema_ready,
                "allow_external_api": bool(req.allow_external_api),
                "external_api_whitelist": ext_whitelist if req.allow_external_api else "",
            },
        )
        ctx.runner.approve_plan_and_continue(
            task_id, extra_instructions=merged_extra
        )
        return {"ok": True, "images": valid_imgs}

    @app.post("/api/tasks/{task_id}/reject-plan")
    def reject_plan(task_id: int, req: RejectPlanRequest) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        if openspec_flow.enabled(task):
            raise HTTPException(409, "请在 OpenSpec 当前版本使用「更新方案」")
        if ctx.runner.is_running(task_id):
            raise HTTPException(status_code=409, detail="任务正在执行中")
        merged_fb, valid_imgs = _merge_text_and_images(
            task,
            req.feedback,
            req.images,
            default_text="请查看下方附带截图并修订方案：",
        )
        if not merged_fb:
            raise HTTPException(status_code=400, detail="请输入纠偏意见或附加至少一张图片")
        ev_img_tag = f"（附 {len(valid_imgs)} 张图）" if valid_imgs else ""
        ctx.db.add_event(
            task_id,
            "PLAN_REJECTED",
            f"人工退回方案并纠偏{ev_img_tag}：{(req.feedback.strip() or '查看附带截图')[:300]}",
        )
        ctx.runner.chat_plan(
            task_id, message=merged_fb, fresh_session=req.fresh_session
        )
        return {"ok": True, "images": valid_imgs}

    # ---------- 人工自测确认（manual_local 模式） ----------
    @app.post("/api/tasks/{task_id}/confirm-selftest")
    def confirm_selftest(task_id: int, req: ConfirmSelftestRequest) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        if ctx.runner.is_running(task_id):
            raise HTTPException(status_code=409, detail="任务正在执行中")
        if task["status"] not in (
            TaskStatus.WAIT_MANUAL_SELFTEST.value,
            TaskStatus.FAILED.value,
        ):
            raise HTTPException(
                status_code=409, detail=f"当前状态 {task['status']} 不在待人工自测阶段"
            )
        if task["status"] != TaskStatus.WAIT_MANUAL_SELFTEST.value and task.get("selftest_mode") != "manual_local":
            raise HTTPException(status_code=409, detail="仅人工自测模式可提交人工结论")
        merged_evidence, valid_imgs = _merge_text_and_images(
            task,
            req.evidence_note,
            req.images,
            default_text=(
                "人工本地自测已通过，详见下方截图证据："
                if req.passed
                else "人工本地自测发现问题，请查看下方截图并修复："
            ),
        )
        if not merged_evidence:
            raise HTTPException(status_code=400, detail="请填写自测证据/问题描述或附加至少一张截图")
        if req.passed and valid_imgs:
            ws_ev = _ensure_task_ws(task)
            ts_ev = datetime.now().strftime("%Y%m%d-%H%M%S")
            for idx_img, img_name in enumerate(valid_imgs, 1):
                src_img = ws_ev.resolve_attachment_path(img_name)
                if src_img is not None and src_img.is_file():
                    dst_img = (
                        ws_ev.evidence_dir
                        / f"manual-selftest-{ts_ev}-{idx_img}{src_img.suffix.lower() or '.png'}"
                    )
                    shutil.copy2(src_img, dst_img)
        ctx.runner.confirm_manual_selftest(
            task_id,
            evidence_note=merged_evidence,
            passed=req.passed,
            fresh_session=req.fresh_session,
        )
        return {"ok": True, "images": valid_imgs}

    @app.post("/api/tasks/{task_id}/case-decision")
    def decide_cases(task_id: int, req: case_revision.CaseDecision) -> Dict[str, Any]:
        if not ctx.db.get_task(task_id):
            raise HTTPException(404, "任务不存在")
        try:
            ctx.runner.decide_cases(task_id, req)
        except (ValueError, RuntimeError) as exc:
            raise HTTPException(409, str(exc)) from exc
        return {"ok": True}

    def _confirm_changes(task, req, source):
        if (task.get("extra_context") or {}).get("pending_case_changes"):
            raise HTTPException(409, "请先确认编码提出的验收修订")
        if not req.case_changes:
            return
        mode = req.selftest_mode.value if req.selftest_mode else task["selftest_mode"]
        if mode == "unit_only" or getattr(req, "decision", "fix") != "fix":
            raise HTTPException(409, "修订验收后必须执行业务自测，不能忽略或仅跑单测")
        try:
            ctx.runner.confirm_rework_cases(task["id"], req.case_changes, source)
        except ValueError as exc:
            raise HTTPException(409, str(exc)) from exc

    # ---------- 独立审查 P0 阻断决策 ----------
    @app.post("/api/tasks/{task_id}/review-decision")
    def review_decision(task_id: int, req: ReviewDecisionRequest) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        if ctx.runner.is_running(task_id):
            raise HTTPException(status_code=409, detail="任务正在执行中")
        if task["status"] not in (
            TaskStatus.WAIT_REVIEW_DECISION.value,
            TaskStatus.FAILED.value,
        ):
            raise HTTPException(
                status_code=409, detail=f"当前状态 {task['status']} 不在审查决策阶段"
            )
        blocker = ignore_review_blocker(task) if req.decision == "ignore" else ""
        if not blocker and req.selftest_mode and req.selftest_mode.value == "unit_only":
            blocker = unit_only_blocker(task)
        if blocker:
            raise HTTPException(status_code=409, detail=blocker)
        merged_note, valid_imgs = _merge_text_and_images(
            task,
            req.note,
            req.images,
            default_text=(
                "请结合下方附带截图按审查意见修复："
                if req.decision == "fix"
                else "人工复核附带截图后忽略本次阻断："
            ),
        )
        _confirm_changes(task, req, "审查打回")
        if req.decision == "fix" and req.selftest_mode is not None:
            new_mode = req.selftest_mode.value
            if new_mode != task.get("selftest_mode"):
                ctx.db.update_task(task_id, selftest_mode=new_mode)
                ctx.db.add_event(
                    task_id,
                    "SELFTEST_MODE_CHANGED",
                    f"审查回炉修复前切换自测模式：{task.get('selftest_mode')} → {new_mode}",
                )
        ctx.runner.handle_review_decision(
            task_id,
            decision=req.decision,
            note=merged_note,
            fresh_session=req.fresh_session,
        )
        return {"ok": True, "images": valid_imgs}

    def _check_retest_ids(task: Dict[str, Any], ids: List[str]) -> None:
        extra = task.get("extra_context") or {}
        if unknown := set(ids) - {c["id"] for c in extra.get("validation_cases") or []}:
            raise HTTPException(status_code=400, detail=f"验收编号不存在：{'、'.join(sorted(unknown))}")
        failed = set((extra.get("selftest_gate") or {}).get("failed_ids") or [])
        if ids and (left := failed - set(ids)):
            raise HTTPException(status_code=400, detail=f"上次失败的场景必须一并复测：{'、'.join(sorted(left))}")

    # ---------- 编码后人工提意见改代码（含 6.审查 / 7.自测 / 8.闸门B / 9.已交付槽位续接） ----------
    @app.post("/api/tasks/{task_id}/code-feedback")
    def submit_code_feedback(task_id: int, req: CodeFeedbackRequest) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        if ctx.runner.is_running(task_id):
            raise HTTPException(status_code=409, detail="任务正在执行中，请先等待完成或中止")
        st = str(task.get("status") or "")
        if st == TaskStatus.CANCELLED.value:
            raise HTTPException(status_code=409, detail="已取消任务不支持提意见改代码")
        pre_code_statuses = {
            TaskStatus.QUEUED.value,
            TaskStatus.INTAKE.value,
            TaskStatus.CLARIFYING.value,
            TaskStatus.ANALYZING.value,
            TaskStatus.WAIT_PLAN_APPROVAL.value,
        }
        if st in pre_code_statuses or (
            st == TaskStatus.FAILED.value
            and str(task.get("current_stage") or "") in ("intake", "clarify", "analyze")
            and not str(task.get("branch_name") or "").strip()
        ):
            raise HTTPException(
                status_code=409,
                detail="当前任务尚未进入编码阶段，请直接在「3.方案」中继续对话修订方案",
            )
        if req.selftest_mode and req.selftest_mode.value == "unit_only" and (blocker := unit_only_blocker(task)):
            raise HTTPException(status_code=409, detail=blocker)
        merged_fb, valid_imgs = _merge_text_and_images(
            task,
            req.feedback,
            req.images,
            default_text="请结合下方附带截图修改当前分支代码：",
        )
        if not merged_fb.strip():
            raise HTTPException(status_code=400, detail="请填写代码修改意见或附带截图")
        _check_retest_ids(task, req.retest_ids)
        _confirm_changes(task, req, "人工返工")
        if req.selftest_mode is not None:
            new_mode = req.selftest_mode.value
            if new_mode != task.get("selftest_mode"):
                ctx.db.update_task(task_id, selftest_mode=new_mode)
                ctx.db.add_event(
                    task_id,
                    "SELFTEST_MODE_CHANGED",
                    f"提意见改代码前切换自测模式：{task.get('selftest_mode')} → {new_mode}",
                )
        ctx.runner.submit_code_feedback(
            task_id,
            feedback=merged_fb,
            fresh_session=req.fresh_session,
            retest_ids=req.retest_ids,
        )
        return {"ok": True, "images": valid_imgs}

    # ---------- 闸门 B：草稿保存与批准交付 ----------
    @app.put("/api/tasks/{task_id}/draft")
    def update_draft(task_id: int, req: UpdateDraftRequest) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task or not task.get("workspace_dir"):
            raise HTTPException(status_code=404, detail="任务或工作区不存在")
        ws = TaskWorkspace(
            ctx.config.paths.agent_workspace_root, task["workspace_dir"]
        )
        updated = ws.write_mr_draft(req.model_dump(exclude_none=True))
        ctx.db.add_event(task_id, "DRAFT_UPDATED", "人工编辑并保存了 MR/禅道草稿")
        return {"ok": True, "mr_draft": updated}

    @app.post("/api/tasks/{task_id}/approve-mr")
    def approve_mr(task_id: int, req: ApproveMrRequest) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        if ctx.runner.is_running(task_id):
            raise HTTPException(status_code=409, detail="任务正在执行中")
        if task["status"] not in (
            TaskStatus.WAIT_MR_APPROVAL.value,
            TaskStatus.FAILED.value,
        ):
            raise HTTPException(
                status_code=409,
                detail=f"当前状态 {task['status']} 不允许触发交付",
            )
        if not req.dry_run_only and (blocker := selftest_blocker(task)):
            raise HTTPException(status_code=409, detail=blocker)
        if not req.dry_run_only and not req.files:
            raise HTTPException(
                status_code=400,
                detail="安全拦截：请至少勾选 1 个要提交的文件，绝不自动 git add -A",
            )
        locked = [
            f"{f['rel_path']}（{f['lock_reason']}）"
            for f in collect_task_changed_files(task, ctx.config.git.ignored_untracked)
            if f.get("lock_reason") and f["path"] in req.files
        ]
        if locked:
            raise HTTPException(status_code=400, detail="本地临时测试不能提交：" + "；".join(locked))

        if task.get("workspace_dir"):
            ws = TaskWorkspace(
                ctx.config.paths.agent_workspace_root, task["workspace_dir"]
            )
            patch = {
                k: v
                for k, v in {
                    "commit_message": req.commit_message,
                    "mr_title": req.mr_title,
                    "mr_description": req.mr_description,
                    "zentao_note": req.zentao_note,
                    "mr_comment_replies": req.mr_comment_replies,
                }.items()
                if v is not None
            }
            if patch:
                ws.write_mr_draft(patch)
            if not req.dry_run_only:
                pow_res = evaluate_proof_of_work(task, ws)
                if pow_res.get("has_blocking_issues"):
                    failed_labels = [
                        f"{it['label']}({it['detail']})"
                        for it in pow_res.get("items") or []
                        if it.get("status") == "fail"
                    ]
                    if ctx.config.pipeline.proof_of_work_strict and not req.force_ignore_pow:
                        raise HTTPException(
                            status_code=400,
                            detail="交付证明硬门禁未通过：" + "；".join(failed_labels),
                        )
                    if req.force_ignore_pow:
                        ctx.db.add_event(
                            task_id,
                            "POW_FORCE_OVERRIDE",
                            f"人工确认带告警强行交付（原因：{req.force_reason or '人工复核放行'}）："
                            + "；".join(failed_labels)[:240],
                        )

        sql_note = ""
        if req.sql_strategy and not req.dry_run_only and task.get("workspace_dir"):
            text = odc_desk.confirm_delivery(task, ws.read_mr_draft()["zentao_note"], req.sql_strategy)
            sql_note = f"，生产 SQL {text}" if text else ""
        action_desc = (
            "人工触发 mr-create.sh --dry-run 预检"
            if req.dry_run_only
            else f"人工批准交付（闸门 B 通过），勾选 {len(req.files)} 个文件，写禅道备注={req.write_zentao_note}，自动回复MR评论={req.auto_reply_mr_comments}{sql_note}"
        )
        ctx.db.add_event(task_id, "MR_APPROVED", action_desc, {"files": req.files})
        ctx.runner.deliver_mr(
            task_id,
            files=req.files,
            write_zentao_note=req.write_zentao_note,
            auto_reply_mr_comments=req.auto_reply_mr_comments,
            dry_run_only=req.dry_run_only,
        )
        return {"ok": True}

    def _serialize_master_release_report(
        report: MasterReleaseReport,
    ) -> Dict[str, Any]:
        md = format_master_release_markdown(report)
        return {
            "ok": report.ok,
            "zentao_id": report.zentao_id,
            "item_type": report.item_type,
            "title": report.title,
            "dry_run": report.dry_run,
            "blocked_reason": report.blocked_reason,
            "execution_strategy": report.sql_plan.execution_strategy,
            "scheduled_time_str": report.sql_plan.scheduled_time_str,
            "sql_count": len(report.sql_plan.items),
            "non_sql_todos": list(report.sql_plan.non_sql_todos),
            "warnings": list(report.warnings),
            "mrs": [
                {
                    "project_path": m.project_path,
                    "mr_iid": m.mr_iid,
                    "web_url": m.web_url,
                    "source_branch": m.source_branch,
                    "assignee_username": m.assignee_username,
                    "already_merged": m.already_merged,
                    "conflict_resolved": bool(
                        m.conflict_heal and m.conflict_heal.resolved
                    ),
                }
                for m in report.mrs
            ],
            "odc_tickets": [
                {
                    "env_keys": tk.env_keys,
                    "flow_instance_ids": tk.flow_instance_ids,
                    "task_type": tk.task_type,
                    "execution_strategy": tk.execution_strategy,
                    "database_summary": tk.database_summary,
                    "ticket_urls": tk.ticket_urls,
                }
                for tk in report.odc_tickets
            ],
            "markdown": md,
        }

    @app.get("/api/master-release/overview")
    def get_master_release_overview() -> Dict[str, Any]:
        ov = ctx.master_release.get_overview_state()
        tasks = ctx.db.list_tasks(limit=200)
        promoted_set = set(ov.get("promoted_zentao_ids") or [])
        delivered_candidates: List[Dict[str, Any]] = []
        task_by_zid: Dict[str, Dict[str, Any]] = {}
        for t in tasks:
            zid = str(t.get("zentao_id") or "")
            if zid and zid not in task_by_zid and t.get("status") != "CANCELLED":
                task_by_zid[zid] = {
                    "id": t["id"],
                    "zentao_id": zid,
                    "item_type": t.get("item_type") or "task",
                    "title": t.get("title") or "",
                    "status": t.get("status") or "",
                    "project": t.get("project") or "",
                    "branch_name": t.get("branch_name") or "",
                    "zentao_url": t.get("zentao_url") or "",
                }
            if t.get("status") == TaskStatus.DELIVERED.value:
                rel_phase, rel_label = derive_task_release_status(
                    t, list(promoted_set)
                )
                delivered_candidates.append(
                    {
                        "id": t["id"],
                        "zentao_id": zid,
                        "item_type": t.get("item_type") or "task",
                        "title": t.get("title") or "",
                        "project": t.get("project") or "",
                        "branch_name": t.get("branch_name") or "",
                        "zentao_url": t.get("zentao_url") or "",
                        "updated_at": t.get("updated_at") or "",
                        "promoted": zid in promoted_set or rel_phase in ("promoted", "merged"),
                        "release_phase": rel_phase,
                        "release_label": rel_label,
                    }
                )
        oc = ctx.config.odc
        return {
            "poller": ctx.master_release_poller.get_status(),
            "odc": {
                "enabled": oc.enabled,
                "base_url": oc.base_url,
                "web_task_url": f"{oc.base_url.rstrip('/')}/#/task",
                "ticket_mode": oc.ticket_mode,
                "configured": bool(oc.username and oc.password),
            },
            "delivered_tasks": delivered_candidates,
            "task_index": task_by_zid,
            "history": ov["history"],
        }

    @app.post("/api/master-release/poll")
    def manual_poll_master_release() -> Dict[str, Any]:
        try:
            return ctx.master_release_poller.poll_once()
        except Exception as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    @app.post("/api/master-release/odc-check")
    def check_master_release_odc() -> Dict[str, Any]:
        return ctx.master_release.check_odc_connectivity()

    @app.post("/api/tasks/{task_id}/release-followup")
    def release_followup(task_id: int, req: ReleaseFollowupRequest) -> Dict[str, Any]:
        co = ctx.master_release
        with co._exec_lock:
            if ctx.runner.is_running(task_id):
                raise HTTPException(status_code=409, detail="任务正在运行，请稍后再试")
            try:
                return co.followups.run(task_id, **req.model_dump())
            except FollowupError as exc:
                raise HTTPException(status_code=409, detail=str(exc)) from exc

    @app.post("/api/tasks/{task_id}/master-release")
    def trigger_task_master_release(
        task_id: int, req: MasterReleaseRequest
    ) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        try:
            report = ctx.master_release.execute_release(
                zentao_id=str(task["zentao_id"]),
                item_type=str(task.get("item_type") or "task"),
                trigger_source="Web 控制台手动触发",
                dry_run=req.dry_run,
                strategy_override=req.strategy_override,
            )
            return _serialize_master_release_report(report)
        except MasterReleaseError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    @app.post("/api/master-release/{zentao_id}")
    def trigger_zentao_master_release(
        zentao_id: str, req: MasterReleaseRequest
    ) -> Dict[str, Any]:
        kind, zid, _ = parse_zentao_ref(zentao_id, base_url=ctx.config.paths.zentao_base_url)
        try:
            report = ctx.master_release.execute_release(
                zentao_id=zid,
                item_type=kind if re.match(r"^(task|bug)", zentao_id, re.I) else "",
                trigger_source="API 按单号触发",
                dry_run=req.dry_run,
                strategy_override=req.strategy_override,
            )
            return _serialize_master_release_report(report)
        except MasterReleaseError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    @app.get("/api/tasks/{task_id}/acceptance/policy")
    def get_acceptance_policy(task_id: int) -> Dict[str, str]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail="任务不存在")
        if derive_task_release_status(task)[0] == "merged":
            return {"mode": "completed"}
        if task["status"] != TaskStatus.DELIVERED.value:
            return {"mode": "pending"}
        return {"mode": acceptance_mode(ctx.config, str(task["zentao_id"]))}

    @app.get("/api/tasks/{task_id}/acceptance/{run_id}/preview")
    def acceptance_preview(task_id: int, run_id: int) -> Response:
        frame = ctx.runner.acceptance_previews.get((task_id, run_id))
        if frame is None:
            raise HTTPException(status_code=404, detail="当前验收没有实时画面")
        headers = {"Cache-Control": "private, no-store", "Cross-Origin-Resource-Policy": "same-origin"}
        try:
            data = frame.read_bytes()
        except FileNotFoundError:
            return Response(status_code=204, headers=headers)
        return Response(data, media_type="image/jpeg", headers=headers)

    @app.post("/api/tasks/{task_id}/acceptance/confirm", status_code=202)
    def confirm_acceptance(task_id: int, req: ConfirmAcceptanceRequest) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail="任务不存在")
        if derive_task_release_status(task)[0] == "merged":
            raise HTTPException(status_code=409, detail="任务已上线完结")
        try:
            validate_confirmation(current_confirmation(ctx.db, task), req)
            ctx.runner.start_acceptance_confirmation(task_id, ctx.master_release, req)
        except RuntimeError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        return {"ok": True, "stage": "acceptance_confirm"}

    @app.post("/api/tasks/{task_id}/acceptance", status_code=202)
    def start_acceptance(task_id: int, req: AcceptanceRequest) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail="任务不存在")
        if task["status"] != TaskStatus.DELIVERED.value:
            raise HTTPException(status_code=409, detail="仅已交付任务可以进行测试环境验收")
        if derive_task_release_status(task)[0] == "merged":
            raise HTTPException(status_code=409, detail="任务已上线完结，无需补验收")
        if not req.deployed:
            raise HTTPException(status_code=400, detail="请先确认当前版本已部署到公共测试环境")
        if not task.get("workspace_dir") or not Path(task["workspace_dir"]).is_dir():
            raise HTTPException(status_code=409, detail="缺少任务工作区，无法读取验收依据")
        try:
            ctx.runner.start_acceptance(task_id, req)
        except RuntimeError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        return {"ok": True, "stage": "acceptance"}

    # ---------- GitLab MR 评审意见闭环 & 单任务预算微调 ----------
    @app.post("/api/tasks/{task_id}/mr-watch/poll")
    def poll_mr_watch(task_id: int) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        try:
            return ctx.mr_poller.poll_task(task_id)
        except MrWatchError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    @app.post("/api/tasks/{task_id}/mr-watch/triage")
    def triage_mr_watch(task_id: int, req: MrWatchFixRequest) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        merged_extra, valid_imgs = _merge_text_and_images(
            task,
            req.extra_note,
            req.images,
            default_text="请结合下方附带截图重点核实选中的 MR 评审意见：",
        )
        try:
            res = ctx.mr_poller.trigger_triage(
                task_id,
                note_ids=req.note_ids,
                extra_note=merged_extra,
            )
            if valid_imgs:
                ctx.db.add_event(
                    task_id,
                    "USER_IMAGE_ATTACHED",
                    f"MR 评审只读核实附带了 {len(valid_imgs)} 张图片",
                    {"images": valid_imgs},
                )
            return res
        except MrWatchError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/api/tasks/{task_id}/mr-watch/fix")
    def fix_mr_watch(task_id: int, req: MrWatchFixRequest) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        if req.selftest_mode and req.selftest_mode.value == "unit_only" and (blocker := unit_only_blocker(task)):
            raise HTTPException(status_code=409, detail=blocker)
        _check_retest_ids(task, req.retest_ids or [])
        merged_extra, valid_imgs = _merge_text_and_images(
            task,
            req.extra_note,
            req.images,
            default_text="请结合下方附带截图修复选中的 MR 评审意见：",
        )
        try:
            res = ctx.mr_poller.trigger_batch_fix(
                task_id,
                note_ids=req.note_ids,
                extra_note=merged_extra,
                fresh_session=req.fresh_session,
                override_escalation=req.override_escalation,
                retest_ids=req.retest_ids,
                case_changes=req.case_changes,
                auto_case_changes=req.auto_case_changes,
                selftest_mode=req.selftest_mode.value if req.selftest_mode else None,
            )
            if isinstance(res, dict):
                res["images"] = valid_imgs
            return res
        except MrWatchError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    @app.post("/api/tasks/{task_id}/mr-watch/toggle")
    def toggle_mr_watch(task_id: int, req: MrWatchToggleRequest) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        extra = dict(task.get("extra_context") or {})
        watch = dict(extra.get("mr_watch") or {})
        watch["enabled"] = bool(req.enabled)
        extra["mr_watch"] = watch
        ctx.db.update_task(task_id, extra_context=extra)
        ctx.db.add_event(
            task_id,
            "MR_WATCH_TOGGLED",
            f"人工{'开启' if req.enabled else '暂停'} MR 评审意见后台轮询",
        )
        return {"ok": True, "mr_watch": watch}

    @app.post("/api/tasks/{task_id}/mr-watch/sync-triage")
    def sync_mr_watch_triage(task_id: int) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        ws_dir = task.get("workspace_dir") or ""
        if not ws_dir or not Path(ws_dir).exists():
            raise HTTPException(status_code=400, detail="当前任务尚未初始化工作区")
        ws = TaskWorkspace(ctx.config.paths.agent_workspace_root, ws_dir)
        triage_md = ws.read_text(ws.mr_triage_path)
        if not triage_md.strip():
            raise HTTPException(status_code=400, detail="当前尚未生成 mr-triage.md 核实报告")
        try:
            return ctx.mr_poller.sync_triage_from_md(task_id, triage_md)
        except MrWatchError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/api/tasks/{task_id}/mr-watch/reply-resolve")
    def reply_resolve_mr_watch(
        task_id: int, req: MrWatchReplyResolveRequest
    ) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        try:
            return ctx.mr_poller.reply_and_resolve_comments(
                task_id,
                [item.model_dump() for item in req.items],
            )
        except MrWatchError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.put("/api/tasks/{task_id}/mr-watch/product-answers")
    def update_mr_watch_product_answers(
        task_id: int, req: MrWatchProductAnswersRequest
    ) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        extra = dict(task.get("extra_context") or {})
        watch = dict(extra.get("mr_watch") or {})
        watch["product_answers"] = req.product_answers.strip()
        extra["mr_watch"] = watch
        ctx.db.update_task(task_id, extra_context=extra)
        ctx.db.add_event(
            task_id,
            "MR_PRODUCT_ANSWERS_SAVED",
            "已保存 MR 评审产品确认口径（合并修复时将自动带入）",
        )
        return {"ok": True, "mr_watch": watch}

    @app.post("/api/tasks/{task_id}/mr-watch/product-qa/prepare")
    def prepare_mr_watch_product_qa(
        task_id: int, req: MrWatchPrepareProductQARequest
    ) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        inq = ctx.runner.prepare_mr_product_inquiry(task_id, note_ids=req.note_ids)
        if not inq:
            raise HTTPException(status_code=400, detail="生成 MR 评审产品沟通草稿失败")
        ctx.db.add_event(
            task_id,
            "MR_PRODUCT_QA_PREPARED",
            f"已为 MR 评审生成 {len(inq.get('biz_questions') or [])} 条待问产品清单，产品={inq.get('product_name') or '待手选'}",
        )
        refreshed = ctx.db.get_task(task_id) or task
        return {
            "inquiry": inq,
            "mr_watch": (refreshed.get("extra_context") or {}).get("mr_watch") or None,
        }

    @app.post("/api/tasks/{task_id}/mr-watch/product-qa/send")
    def send_mr_watch_product_qa(
        task_id: int, req: SendProductInquiryRequest
    ) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        extra = dict(task.get("extra_context") or {})
        watch = dict(extra.get("mr_watch") or {})
        inq_id = watch.get("product_qa_inquiry_id")
        inq = ctx.db.get_inquiry(int(inq_id)) if inq_id else None
        if not inq:
            inq = ctx.runner.prepare_mr_product_inquiry(task_id)
        if not inq:
            raise HTTPException(status_code=400, detail="请先生成 MR 评审产品沟通草稿")

        try:
            product_open_id = req.product_open_id.strip()
            product_name = req.product_name.strip()
            if not product_open_id or not product_name:
                uinfo = get_dingtalk_user_by_id(ctx.config, req.product_user_id)
                product_open_id = product_open_id or uinfo.get("open_id", "")
                product_name = product_name or uinfo.get("name", "")

            group_id = inq.get("group_id") or ""
            group_name = (
                req.group_name.strip()
                or inq.get("group_name")
                or f"#{task['zentao_id']} {task['title'][:24]}"
            )
            if req.channel == "group" and not group_id:
                me = get_self_dingtalk_info(ctx.config)
                members = [
                    me.get("user_id", ""),
                    req.product_user_id,
                    req.tester_user_id,
                    *(req.extra_member_ids or []),
                ]
                group_id = create_task_group(
                    ctx.config, group_name=group_name, member_user_ids=members
                )
                ctx.db.add_event(
                    task_id,
                    "PRODUCT_GROUP_CREATED",
                    f"已为 MR 评审建立任务专项群「{group_name}」({group_id})，成员含产品 {product_name}",
                )

            final_content = adapt_draft_content_for_channel(
                req.draft_content, req.channel
            )
            send_res = send_inquiry_message(
                ctx.config,
                channel=req.channel,
                group_id=group_id,
                product_user_id=req.product_user_id,
                product_open_id=product_open_id,
                title=req.draft_title,
                content=final_content,
            )
        except ProductQAError as exc:
            ctx.db.update_inquiry(inq["id"], error_message=str(exc)[:400])
            raise HTTPException(status_code=502, detail=str(exc)) from exc

        updated = ctx.db.update_inquiry(
            inq["id"],
            status="SENT_WAITING",
            channel=req.channel,
            product_user_id=req.product_user_id,
            product_open_id=product_open_id,
            product_name=product_name,
            product_source=req.product_source or inq.get("product_source") or "manual",
            tester_name=req.tester_name,
            tester_user_id=req.tester_user_id,
            group_id=group_id,
            group_name=group_name,
            extra_member_ids=req.extra_member_ids,
            draft_title=req.draft_title,
            draft_content=final_content,
            sent_msg_id=send_res.get("sent_msg_id", ""),
            sent_at=send_res.get("sent_at", ""),
            error_message="",
        )
        ch_desc = (
            f"专项群「{group_name}」并 @{product_name}"
            if req.channel == "group"
            else f"钉钉私聊给 {product_name}"
        )
        ctx.db.add_event(
            task_id,
            "MR_PRODUCT_INQUIRY_SENT",
            f"已通过{ch_desc}发送 MR 评审口径确认清单，后台每 {ctx.config.product_qa.poll_interval_sec // 60} 分钟自动拉取回复",
        )
        return {"inquiry": updated}

    @app.post("/api/tasks/{task_id}/mr-watch/product-qa/poll")
    def poll_mr_watch_product_qa(task_id: int) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        watch = (task.get("extra_context") or {}).get("mr_watch") or {}
        inq_id = watch.get("product_qa_inquiry_id")
        inq = ctx.db.get_inquiry(int(inq_id)) if inq_id else None
        if not inq:
            raise HTTPException(status_code=404, detail="当前任务暂无 MR 评审产品沟通单")
        if inq["status"] not in ("SENT_WAITING", "REPLIED_DONE"):
            raise HTTPException(status_code=400, detail="MR 产品沟通单尚未发送，无法拉取回复")
        try:
            res = ctx.product_poller.poll_one(inq["id"])
            refreshed = ctx.db.get_task(task_id) or task
            res["mr_watch"] = (refreshed.get("extra_context") or {}).get("mr_watch") or None
            return res
        except ProductQAError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    @app.post("/api/tasks/{task_id}/mr-watch/product-qa/absorb")
    def absorb_mr_watch_product_replies(
        task_id: int, req: MrWatchAbsorbProductRepliesRequest
    ) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        extra = dict(task.get("extra_context") or {})
        watch = dict(extra.get("mr_watch") or {})
        inq_id = watch.get("product_qa_inquiry_id")
        inq = ctx.db.get_inquiry(int(inq_id)) if inq_id else None
        if not inq:
            raise HTTPException(status_code=404, detail="当前任务暂无 MR 评审产品沟通单")

        pending = list(inq.get("pending_replies") or [])
        confirmed_all = list(inq.get("replies") or [])
        chosen: List[Dict[str, Any]] = []
        remaining_pending: List[Dict[str, Any]] = []
        if pending:
            wanted = set(req.reply_ids or [])
            for r in pending:
                if not wanted or r["id"] in wanted:
                    chosen.append(r)
                    confirmed_all.append(r)
                else:
                    remaining_pending.append(r)
        elif confirmed_all:
            chosen = confirmed_all

        if not chosen and not req.extra_note.strip():
            raise HTTPException(status_code=400, detail="暂无可吸收的产品回复")

        updated_inq = ctx.db.update_inquiry(
            inq["id"],
            status="REPLIED_DONE",
            replies=confirmed_all,
            pending_replies=remaining_pending,
        )
        answer_block = format_replies_for_mr_answers(
            inquiry=updated_inq, replies=chosen, extra_note=req.extra_note
        )
        prev_ans = str(watch.get("product_answers") or "").strip()
        watch["product_answers"] = (
            (prev_ans + "\n\n" + answer_block) if prev_ans else answer_block
        )
        extra["mr_watch"] = watch
        ctx.db.update_task(task_id, extra_context=extra)
        ctx.db.add_event(
            task_id,
            "MR_PRODUCT_REPLIES_ABSORBED",
            f"已吸收 {len(chosen)} 条 MR 评审产品回复到修复口径（合并修复时自动带入）",
        )
        return {"ok": True, "inquiry": updated_inq, "mr_watch": watch}

    _VALID_AI_STAGES = {"clarify", "analyze", "implement", "selftest", "review", "draft_mr"}
    _VALID_ENGINES = {"claude", "agy", "codex", "mock"}

    def _apply_stage_engine_overrides(
        task: Dict[str, Any],
        stage_engines: Dict[str, Dict[str, Any]],
        *,
        base_overrides: Optional[Dict[str, Any]] = None,
    ) -> Tuple[Dict[str, Any], Dict[str, Any], List[str]]:
        """更新单任务各阶段 AI 引擎与模型；若某阶段切换了不同 CLI 引擎，自动清理该阶段旧 session_id 防不兼容。"""
        eng_overrides = dict(
            base_overrides if base_overrides is not None else (task.get("engine_overrides") or {})
        )
        smap = dict(task.get("session_map") or {})
        changes: List[str] = []
        for st, cfg_patch in stage_engines.items():
            if st not in _VALID_AI_STAGES:
                raise HTTPException(status_code=400, detail=f"不支持切换引擎的阶段: {st}")
            if not isinstance(cfg_patch, dict):
                continue
            prev_eff = ctx.runner.resolve_stage_engine(task, st)
            cur_ov = dict(eng_overrides.get(st) or {})
            new_eng = cfg_patch.get("engine")
            new_mod = cfg_patch.get("model")
            new_effort = cfg_patch.get("effort")
            if new_eng is not None:
                eng_norm = str(new_eng).strip().lower()
                if openspec_flow.enabled(task) and st == "analyze" and eng_norm not in ("codex", "mock"):
                    raise HTTPException(400, "OpenSpec 分析请选择 Codex")
                if eng_norm not in _VALID_ENGINES:
                    raise HTTPException(
                        status_code=400,
                        detail=f"不支持的 AI 引擎: {new_eng}（可选: claude / agy / codex / mock）",
                    )
                cur_ov["engine"] = eng_norm
                if eng_norm != prev_eff.engine:
                    # 跨引擎切换且未显式附带新模型/思考强度时，主动清空旧引擎的模型与思考强度
                    if new_mod is None:
                        cur_ov["model"] = ""
                    if new_effort is None:
                        cur_ov["effort"] = ""
            if new_mod is not None:
                cur_ov["model"] = str(new_mod).strip()
            if new_effort is not None:
                eff_norm = str(new_effort).strip().lower()
                if eff_norm and not re.fullmatch(r"[a-z]+", eff_norm):
                    raise HTTPException(status_code=400, detail=f"非法的思考强度: {new_effort}")
                cur_ov["effort"] = eff_norm
            eng_overrides[st] = cur_ov

            eff_eng_now = cur_ov.get("engine", prev_eff.engine)
            eff_mod_now = cur_ov.get("model", prev_eff.model or "")
            eff_effort_now = cur_ov.get("effort", prev_eff.effort or "")
            if eff_eng_now != prev_eff.engine:
                # 跨 CLI 引擎切换后旧 session_id 不可复用，主动清除避免 --resume 报错
                smap.pop(st, None)
            if (
                eff_eng_now != prev_eff.engine
                or eff_mod_now != (prev_eff.model or "")
                or eff_effort_now != (prev_eff.effort or "")
            ):
                mod_tag = f"/{eff_mod_now}" if eff_mod_now else ""
                effort_tag = f"@{eff_effort_now}" if eff_effort_now else ""
                changes.append(f"{st}→{eff_eng_now}{mod_tag}{effort_tag}")
        return eng_overrides, smap, changes

    def _prune_default_stage_overrides(eng_overrides: Dict[str, Any]) -> Dict[str, Any]:
        """剔除与全局默认完全一致的阶段覆盖项，使恢复默认后不再残留「已定制」或固化配置。"""
        cleaned: Dict[str, Any] = {}
        for st, raw_ov in (eng_overrides or {}).items():
            if not isinstance(raw_ov, dict) or st not in _VALID_AI_STAGES:
                if raw_ov:
                    cleaned[st] = raw_ov
                continue
            cur_ov = dict(raw_ov)
            base_cfg = ctx.runner.resolve_stage_engine({"engine_overrides": {}}, st)
            now_cfg = ctx.runner.resolve_stage_engine({"engine_overrides": {st: cur_ov}}, st)
            if now_cfg.engine == base_cfg.engine:
                cur_ov.pop("engine", None)
                if (now_cfg.model or "") == (base_cfg.model or ""):
                    cur_ov.pop("model", None)
                if (now_cfg.effort or "") == (base_cfg.effort or ""):
                    cur_ov.pop("effort", None)
            else:
                if not (now_cfg.model or ""):
                    cur_ov.pop("model", None)
                if not (now_cfg.effort or ""):
                    cur_ov.pop("effort", None)
            if abs(float(now_cfg.max_budget_usd or 0.0) - float(base_cfg.max_budget_usd or 0.0)) <= 1e-6:
                cur_ov.pop("max_budget_usd", None)
            if int(now_cfg.max_tool_calls or 0) == int(base_cfg.max_tool_calls or 0):
                cur_ov.pop("max_tool_calls", None)
            if cur_ov:
                cleaned[st] = cur_ov
        return cleaned

    @app.post("/api/tasks/{task_id}/budget")
    def raise_task_budget(task_id: int, req: RaiseBudgetRequest) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        if (
            req.max_task_cost_usd is None
            and not req.stage_budgets
            and not req.stage_tool_calls
            and not req.stage_engines
        ):
            raise HTTPException(status_code=400, detail="未提供任何预算或引擎调整项")

        valid_stages = _VALID_AI_STAGES
        extra = dict(task.get("extra_context") or {})
        default_total = float(ctx.config.pipeline.max_task_cost_usd or 0.0)
        prev_override_total = extra.get("max_task_cost_usd_override")
        prev_total = float(prev_override_total if prev_override_total is not None else default_total)
        prev_stage_eff = {st: ctx.runner.resolve_stage_engine(task, st) for st in valid_stages}

        eng_overrides = dict(task.get("engine_overrides") or {})
        smap = dict(task.get("session_map") or {})
        budget_changes: List[str] = []
        engine_changes: List[str] = []

        if req.max_task_cost_usd is not None:
            val = float(req.max_task_cost_usd)
            if abs(val - default_total) <= 1e-6:
                extra.pop("max_task_cost_usd_override", None)
            else:
                extra["max_task_cost_usd_override"] = val
            if abs(val - prev_total) > 1e-6:
                budget_changes.append(f"总预算={'不限' if val == 0 else f'${val:.2f}'}")

        if req.stage_budgets:
            for st, val in req.stage_budgets.items():
                if st not in valid_stages:
                    raise HTTPException(status_code=400, detail=f"不支持的阶段: {st}")
                fval = max(0.0, float(val))
                cur_ov = dict(eng_overrides.get(st) or {})
                cur_ov["max_budget_usd"] = fval
                eng_overrides[st] = cur_ov
                if abs(fval - float(prev_stage_eff[st].max_budget_usd or 0.0)) > 1e-6:
                    budget_changes.append(f"{st}={'不限' if fval == 0 else f'${fval:.2f}'}")

        if req.stage_tool_calls:
            for st, val in req.stage_tool_calls.items():
                if st not in valid_stages:
                    raise HTTPException(status_code=400, detail=f"不支持的阶段: {st}")
                ival = max(0, int(val))
                cur_ov = dict(eng_overrides.get(st) or {})
                cur_ov["max_tool_calls"] = ival
                eng_overrides[st] = cur_ov
                if ival != int(prev_stage_eff[st].max_tool_calls or 0):
                    budget_changes.append(f"{st}工具上限={'不限' if ival == 0 else f'{ival}次'}")

        if req.stage_engines:
            eng_overrides, smap, engine_changes = _apply_stage_engine_overrides(
                task, req.stage_engines, base_overrides=eng_overrides
            )

        eng_overrides = _prune_default_stage_overrides(eng_overrides)
        changes = budget_changes + engine_changes

        ctx.db.update_task(
            task_id,
            extra_context=extra,
            engine_overrides=eng_overrides,
            session_map=smap,
        )
        desc = "，".join(changes) if changes else "保持原有引擎/预算配置"
        ctx.db.add_event(
            task_id,
            "ENGINE_CHANGED" if engine_changes and not budget_changes else "BUDGET_RAISED",
            f"人工调整本任务引擎/预算：{desc}",
        )
        override_total = extra.get("max_task_cost_usd_override")
        effective_total = float(
            override_total
            if override_total is not None
            else (ctx.config.pipeline.max_task_cost_usd or 0.0)
        )
        return {
            "ok": True,
            "max_task_cost_usd": effective_total,
            "engine_overrides": eng_overrides,
            "engine_changes": engine_changes,
        }

    # ---------- 重试、中止与取消 ----------
    @app.post("/api/tasks/{task_id}/retry")
    def retry_task(task_id: int, req: RetryStageRequest) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        if ctx.runner.is_running(task_id):
            raise HTTPException(status_code=409, detail="任务正在执行中")
        if (task.get("extra_context") or {}).get("pending_case_changes"):
            raise HTTPException(409, "请先确认编码提出的验收修订")
        target = req.stage or task.get("current_stage") or "intake"
        if openspec_flow.enabled(task):
            if target not in ("intake", "clarify", "analyze"):
                try:
                    openspec_flow.approved(task, _ensure_task_ws(task))
                except (ValueError, OSError) as exc:
                    raise HTTPException(409, str(exc)) from exc
            if req.external_api_whitelist.strip() and req.external_api_whitelist.strip() != task["extra_context"].get("external_api_whitelist"):
                raise HTTPException(409, "扩大外部接口授权范围须重新核对并批准方案")
        if target in ("draft_mr", "deliver") and (blocker := selftest_blocker(task)):
            raise HTTPException(status_code=409, detail=blocker)
        eng_tag = ""
        if target in _VALID_AI_STAGES and (req.engine is not None or req.model is not None):
            eng_ov, smap_new, eng_changes = _apply_stage_engine_overrides(
                task,
                {
                    target: {
                        k: v
                        for k, v in {"engine": req.engine, "model": req.model}.items()
                        if v is not None
                    }
                },
            )
            ctx.db.update_task(task_id, engine_overrides=_prune_default_stage_overrides(eng_ov), session_map=smap_new)
            if eng_changes:
                eng_tag = f"（切换引擎：{'，'.join(eng_changes)}）"
                ctx.db.add_event(task_id, "ENGINE_CHANGED", f"重跑前切换引擎：{'，'.join(eng_changes)}")
        merged_fb, valid_imgs = _merge_text_and_images(
            task,
            req.feedback,
            req.images,
            default_text="请查看下方附带截图并按要求重跑本阶段：",
        )
        ev_img_tag = f"（附 {len(valid_imgs)} 张图）" if valid_imgs else ""
        if target == "selftest" and (whitelist := req.external_api_whitelist.strip()):
            ctx.db.mutate_extra_context(task_id, lambda extra: extra.update(
                allow_external_api=True, external_api_whitelist=whitelist))
            ctx.db.add_event(task_id, "EXTERNAL_API_AUTHORIZED", f"⚠️ 重跑自测前人工授权外部 API：{whitelist}")
        ctx.db.add_event(
            task_id,
            "STAGE_RETRY",
            f"人工触发从阶段 [{target}] 重跑{eng_tag}{ev_img_tag}",
            {"feedback": merged_fb, "images": valid_imgs, "resume_session": req.resume_session},
        )
        ctx.runner.retry_from_stage(
            task_id,
            stage=target,
            feedback=merged_fb,
            resume_session=req.resume_session,
        )
        return {"ok": True, "stage": target, "images": valid_imgs}

    @app.post("/api/tasks/{task_id}/stop")
    def stop_task(task_id: int) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        stopped = ctx.runner.stop_task(task_id)
        if not stopped:
            cleaned = 0
            for r in ctx.db.list_step_runs(task_id):
                if r.get("status") == "RUNNING":
                    ctx.db.finish_step_run(
                        r["id"],
                        status="FAILED",
                        exit_code=130,
                        summary="进程已失联，人工复位中止",
                    )
                    cleaned += 1
            running_task_statuses = {
                TaskStatus.INTAKE.value,
                TaskStatus.ANALYZING.value,
                TaskStatus.IMPLEMENTING.value,
                TaskStatus.BUILDING_TESTING.value,
                TaskStatus.SELFTESTING.value,
                TaskStatus.REVIEWING.value,
                TaskStatus.DRAFTING_MR.value,
                TaskStatus.DELIVERING.value,
            }
            if task.get("status") in running_task_statuses:
                ctx.db.update_task(
                    task_id,
                    status=TaskStatus.FAILED.value,
                    error_message="已被人工中止/复位，可直接点重跑",
                )
                ctx.db.add_event(task_id, "TASK_STOPPED", "人工复位了未存活的运行状态")
            elif cleaned:
                ctx.db.add_event(
                    task_id,
                    "TASK_STOPPED",
                    f"人工清理了 {cleaned} 条失联步骤记录（保留当前任务状态 {task.get('status')}）",
                )
            ctx.runner._publish_state(task_id)
            return {"ok": True, "mode": "reset"}
        ctx.db.add_event(task_id, "TASK_STOP_REQUESTED", "人工触发中止当前正在运行的步骤")
        return {"ok": True, "mode": "signaled"}

    @app.post("/api/tasks/{task_id}/takeover")
    def take_over_task(task_id: int) -> Dict[str, Any]:
        try:
            slots = ctx.runner.take_over(task_id)
        except LookupError as exc:
            raise HTTPException(404, str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(409, str(exc)) from exc
        return {"ok": True, "released_repo_slots": slots}

    @app.post("/api/tasks/{task_id}/cancel")
    def cancel_task(task_id: int) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        if ctx.runner.is_running(task_id):
            raise HTTPException(
                status_code=409, detail="任务正在运行，请先点中止再取消"
            )
        released_slots = ctx.db.release_all_task_repo_slots(task_id)
        if not released_slots and task.get("repo_slot"):
            ctx.db.release_repo_slot(task["repo_slot"], task_id=task_id)
            released_slots = [task["repo_slot"]]
        ctx.db.update_task(task_id, status=TaskStatus.CANCELLED.value, repo_slot=None)
        ctx.db.add_event(
            task_id,
            "TASK_CANCELLED",
            f"任务已取消并释放仓库锁（{', '.join(released_slots) or '无占用槽位'}）",
        )
        ctx.runner._publish_state(task_id)
        return {"ok": True}

    return app


app = create_app()
