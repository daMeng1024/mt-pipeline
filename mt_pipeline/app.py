"""FastAPI 后端应用：提供 8 阶段流水线 API、多轮续聊、SSE 实时推流与本地静态控制台。"""

from __future__ import annotations

import asyncio
import json
import queue
import time
from datetime import datetime
from pathlib import Path
from typing import Any, AsyncIterator, Dict, List, Optional

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, PlainTextResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

from mt_pipeline.config import AppConfig, load_config
from mt_pipeline.db import Database
from mt_pipeline.engines import format_takeover_command
from mt_pipeline.gates import evaluate_proof_of_work
from mt_pipeline.models import (
    AbsorbProductReplyRequest,
    ApproveMrRequest,
    ApprovePlanRequest,
    ChatPlanRequest,
    ConfirmSelftestRequest,
    CreateTaskRequest,
    EnqueueInboxRequest,
    MrWatchFixRequest,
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
)
from mt_pipeline.mr_watch import MrReviewPoller, MrWatchError
from mt_pipeline.notifier import ShaniuNotifier
from mt_pipeline.quotas import QuotaService
from mt_pipeline.product_qa import (
    ProductQAError,
    ProductReplyPoller,
    adapt_draft_content_for_channel,
    create_task_group,
    format_replies_for_plan_resume,
    get_dingtalk_user_by_id,
    get_self_dingtalk_info,
    search_dingtalk_users,
    send_inquiry_message,
)
from mt_pipeline.repo_pool import RepoPoolManager, list_changed_relative_paths
from mt_pipeline.runner import PipelineRunner
from mt_pipeline.trace import TaskEventBus, read_trace_entries
from mt_pipeline.workspace import TaskWorkspace
from mt_pipeline.zentao import ZentaoError, parse_zentao_ref, scan_assigned_to_me


class PipelineContext:
    def __init__(self, config: AppConfig) -> None:
        self.config = config
        self.db = Database(config.paths.db_path)
        self.db.sync_repo_slots(config.repo_pool)
        self.repo_pool = RepoPoolManager(config, self.db)
        self.notifier = ShaniuNotifier(config)
        self.event_bus = TaskEventBus()
        self.runner = PipelineRunner(
            config, self.db, self.repo_pool, self.notifier, event_bus=self.event_bus
        )
        self.product_poller = ProductReplyPoller(
            config, self.db, self.runner, self.notifier
        )
        self.product_poller.start()
        self.mr_poller = MrReviewPoller(
            config, self.db, self.runner, self.notifier
        )
        self.mr_poller.start()
        self.quota_service = QuotaService(config)
        self._inbox_cache: Optional[Dict[str, Any]] = None
        self._inbox_cache_ts: float = 0.0


def create_app(config: Optional[AppConfig] = None) -> FastAPI:
    cfg = config or load_config()
    ctx = PipelineContext(cfg)

    app = FastAPI(title="mt-pipeline 研发自动化流水台", version="0.2.1")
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
            "version": "0.2.1",
            "base_url": ctx.config.server.base_url,
            "notifications_enabled": ctx.config.notifications.enabled,
            "pipeline": ctx.config.pipeline.model_dump(),
            "mr_watch": ctx.config.mr_watch.model_dump(),
            "quotas": {
                **ctx.config.quotas.model_dump(),
                "cache_ttl_sec": ctx.quota_service.cache_ttl_sec,
            },
            "projects_config": {
                k: v.model_dump() for k, v in ctx.config.projects.items()
            },
            "default_engines": {
                k: v.model_dump() for k, v in ctx.config.engines.items()
            },
            "projects": sorted({r.project for r in ctx.config.repo_pool}),
        }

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
            task = ctx.db.create_task(
                zentao_id=zentao_id,
                item_type=item_type,
                zentao_url=zentao_url,
                title=item.title or f"禅道 {item_type}-{zentao_id}",
                project=item.project,
                selftest_mode=item.selftest_mode.value,
                user_notes=item.user_notes,
                repo_slot=item.repo_slot or None,
                extra_context={"source": "zentao_inbox"},
            )
            ctx.db.add_event(
                task["id"],
                "TASK_CREATED",
                f"从禅道待办池选入：{item_type}-{zentao_id}（项目：{item.project}，自测模式：{item.selftest_mode.value}）",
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
            ctx.db.add_event(
                int(lock_tid), "REPO_RELEASED", f"人工释放仓库槽位 {slot_name}"
            )
        return {"ok": True, "slot": slot_name}

    # ---------- 任务管理 ----------
    @app.get("/api/tasks")
    def list_tasks() -> Dict[str, Any]:
        tasks = ctx.db.list_tasks(limit=100)
        for t in tasks:
            t["is_running"] = ctx.runner.is_running(t["id"])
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

        extra_ctx: Dict[str, Any] = {
            "skip_zentao_fetch": req.skip_zentao_fetch,
            "manual_title": req.manual_title,
            "manual_desc": req.manual_desc,
            "existing_branch": req.existing_branch,
        }

        task = ctx.db.create_task(
            zentao_id=zentao_id,
            item_type=item_type,
            zentao_url=zentao_url,
            title=req.manual_title or f"禅道 {item_type}-{zentao_id}",
            project=req.project,
            selftest_mode=req.selftest_mode.value,
            test_command=req.test_command.strip(),
            user_notes=req.user_notes,
            repo_slot=req.repo_slot or None,
            branch_name=req.existing_branch or None,
            engine_overrides=req.engine_overrides,
            extra_context=extra_ctx,
        )
        ctx.db.add_event(
            task["id"],
            "TASK_CREATED",
            f"手工录单：{item_type}-{zentao_id}（项目：{req.project}，自测模式：{req.selftest_mode.value}）",
        )

        if req.auto_start:
            ctx.runner.start_to_plan_gate(task["id"])
            task = ctx.db.get_task(task["id"]) or task

        task["is_running"] = ctx.runner.is_running(task["id"])
        return {"task": task}

    @app.get("/api/tasks/{task_id}")
    def get_task_detail(task_id: int) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")

        task["is_running"] = ctx.runner.is_running(task_id)
        artifacts: Dict[str, Any] = {}
        proof_of_work: Optional[Dict[str, Any]] = None
        if task.get("workspace_dir"):
            ws = TaskWorkspace(
                ctx.config.paths.agent_workspace_root, task["workspace_dir"]
            )
            artifacts = ws.snapshot_artifacts()
            proof_of_work = evaluate_proof_of_work(task, ws)

        changed_files = []
        if task.get("repo_path") and Path(task["repo_path"]).exists():
            changed_files = list_changed_relative_paths(
                task["repo_path"], ctx.config.git.ignored_untracked
            )

        step_runs = ctx.db.list_step_runs(task_id)
        live_progress: Optional[Dict[str, Any]] = None
        active_run = next((r for r in step_runs if r.get("status") == "RUNNING"), None)
        if active_run:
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
        plan_chat_user_rounds = sum(
            1 for m in messages if m.get("stage") == "analyze" and m.get("role") == "user"
        )
        extra_ctx = task.get("extra_context") or {}
        override_total = extra_ctx.get("max_task_cost_usd_override")
        effective_budget = float(
            override_total
            if override_total is not None
            else (ctx.config.pipeline.max_task_cost_usd or 0.0)
        )
        ai_stages = ("analyze", "implement", "selftest", "review", "draft_mr")
        overrides_map = task.get("engine_overrides") or {}
        stage_budgets: Dict[str, Any] = {}
        for st in ai_stages:
            base_cfg = ctx.config.engines.get(st)
            eff_cfg = ctx.runner.resolve_stage_engine(task, st)
            st_ov = overrides_map.get(st) if isinstance(overrides_map.get(st), dict) else {}
            stage_budgets[st] = {
                "limit_usd": float(eff_cfg.max_budget_usd or 0.0),
                "default_usd": float(base_cfg.max_budget_usd if base_cfg else 0.0),
                "max_tool_calls": int(eff_cfg.max_tool_calls or 0),
                "default_tool_calls": int(base_cfg.max_tool_calls if base_cfg else 0),
                "overridden": ("max_budget_usd" in st_ov) or ("max_tool_calls" in st_ov),
            }

        return {
            "task": task,
            "artifacts": artifacts,
            "proof_of_work": proof_of_work,
            "file_conflicts": extra_ctx.get("file_conflicts") or [],
            "mr_watch": extra_ctx.get("mr_watch") or None,
            "budget": {
                "spent_usd": float(task.get("total_cost_usd") or 0.0),
                "limit_usd": effective_budget,
                "default_limit_usd": float(ctx.config.pipeline.max_task_cost_usd or 0.0),
                "stage_budgets": stage_budgets,
            },
            "plan_chat_rounds": plan_chat_user_rounds,
            "plan_chat_fresh_hint": plan_chat_user_rounds
            >= ctx.config.pipeline.plan_chat_fresh_hint_rounds,
            "changed_files": changed_files,
            "step_runs": step_runs,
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
    def absorb_product_replies(
        task_id: int, req: AbsorbProductReplyRequest
    ) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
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

        resume_msg = format_replies_for_plan_resume(
            inquiry=inq, replies=chosen, extra_note=req.extra_note
        )
        ctx.db.update_inquiry(
            inq["id"],
            status="REPLIED_DONE",
            replies=confirmed_all,
            pending_replies=remaining_pending,
        )
        ctx.db.add_event(
            task_id,
            "PRODUCT_REPLY_ABSORBED",
            f"人工确认吸收 {len(chosen)} 条产品回复并触发原会话续聊更新方案",
        )
        ctx.runner.chat_plan(task_id, message=resume_msg, fresh_session=False)
        return {"ok": True, "absorbed_count": len(chosen)}

    # ---------- 闸门 A：方案多轮续聊与批准 ----------
    @app.post("/api/tasks/{task_id}/chat-plan")
    def chat_plan(task_id: int, req: ChatPlanRequest) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        if ctx.runner.is_running(task_id):
            raise HTTPException(status_code=409, detail="任务正在执行中")
        ctx.db.add_event(
            task_id,
            "PLAN_CHAT",
            f"方案多轮续聊（{'新会话' if req.fresh_session else '续聊原会话'}）：{req.message[:200]}",
        )
        ctx.runner.chat_plan(
            task_id, message=req.message, fresh_session=req.fresh_session
        )
        return {"ok": True}

    @app.post("/api/tasks/{task_id}/approve-plan")
    def approve_plan(task_id: int, req: ApprovePlanRequest) -> Dict[str, Any]:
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

        updates: Dict[str, Any] = {}
        if req.selftest_mode is not None:
            updates["selftest_mode"] = req.selftest_mode.value
        if req.test_command is not None:
            updates["test_command"] = req.test_command.strip()
        if updates:
            ctx.db.update_task(task_id, **updates)

        if req.plan_content is not None and task.get("workspace_dir"):
            ws = TaskWorkspace(
                ctx.config.paths.agent_workspace_root, task["workspace_dir"]
            )
            ws.write_text(ws.plan_path, req.plan_content)

        ctx.db.add_event(
            task_id,
            "PLAN_APPROVED",
            f"人工批准方案（闸门 A 通过，自测模式={req.selftest_mode.value if req.selftest_mode else task.get('selftest_mode')}）",
            {"extra_instructions": req.extra_instructions},
        )
        ctx.runner.approve_plan_and_continue(
            task_id, extra_instructions=req.extra_instructions
        )
        return {"ok": True}

    @app.post("/api/tasks/{task_id}/reject-plan")
    def reject_plan(task_id: int, req: RejectPlanRequest) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        if ctx.runner.is_running(task_id):
            raise HTTPException(status_code=409, detail="任务正在执行中")
        ctx.db.add_event(
            task_id,
            "PLAN_REJECTED",
            f"人工退回方案并纠偏：{req.feedback[:300]}",
        )
        ctx.runner.chat_plan(
            task_id, message=req.feedback, fresh_session=req.fresh_session
        )
        return {"ok": True}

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
        ctx.runner.confirm_manual_selftest(
            task_id,
            evidence_note=req.evidence_note,
            passed=req.passed,
            fresh_session=req.fresh_session,
        )
        return {"ok": True}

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
        ctx.runner.handle_review_decision(
            task_id,
            decision=req.decision,
            note=req.note,
            fresh_session=req.fresh_session,
        )
        return {"ok": True}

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
        if not req.dry_run_only and not req.files:
            raise HTTPException(
                status_code=400,
                detail="安全拦截：请至少勾选 1 个要提交的文件，绝不自动 git add -A",
            )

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

        action_desc = (
            "人工触发 mr-create.sh --dry-run 预检"
            if req.dry_run_only
            else f"人工批准交付（闸门 B 通过），勾选 {len(req.files)} 个文件，写禅道备注={req.write_zentao_note}"
        )
        ctx.db.add_event(task_id, "MR_APPROVED", action_desc, {"files": req.files})
        ctx.runner.deliver_mr(
            task_id,
            files=req.files,
            write_zentao_note=req.write_zentao_note,
            dry_run_only=req.dry_run_only,
        )
        return {"ok": True}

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

    @app.post("/api/tasks/{task_id}/mr-watch/fix")
    def fix_mr_watch(task_id: int, req: MrWatchFixRequest) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        try:
            return ctx.mr_poller.trigger_batch_fix(
                task_id,
                note_ids=req.note_ids,
                extra_note=req.extra_note,
                fresh_session=req.fresh_session,
                override_escalation=req.override_escalation,
            )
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

    @app.post("/api/tasks/{task_id}/budget")
    def raise_task_budget(task_id: int, req: RaiseBudgetRequest) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        valid_stages = {"analyze", "implement", "selftest", "review", "draft_mr"}
        extra = dict(task.get("extra_context") or {})
        eng_overrides = dict(task.get("engine_overrides") or {})
        changes: List[str] = []

        if req.max_task_cost_usd is not None:
            val = float(req.max_task_cost_usd)
            extra["max_task_cost_usd_override"] = val
            changes.append(f"总预算={'不限' if val == 0 else f'${val:.2f}'}")

        if req.stage_budgets:
            for st, val in req.stage_budgets.items():
                if st not in valid_stages:
                    raise HTTPException(status_code=400, detail=f"不支持的阶段: {st}")
                fval = max(0.0, float(val))
                cur_ov = dict(eng_overrides.get(st) or {})
                cur_ov["max_budget_usd"] = fval
                eng_overrides[st] = cur_ov
                changes.append(f"{st}={'不限' if fval == 0 else f'${fval:.2f}'}")

        if req.stage_tool_calls:
            for st, val in req.stage_tool_calls.items():
                if st not in valid_stages:
                    raise HTTPException(status_code=400, detail=f"不支持的阶段: {st}")
                ival = max(0, int(val))
                cur_ov = dict(eng_overrides.get(st) or {})
                cur_ov["max_tool_calls"] = ival
                eng_overrides[st] = cur_ov
                changes.append(f"{st}工具上限={'不限' if ival == 0 else f'{ival}次'}")

        if not changes:
            raise HTTPException(status_code=400, detail="未提供任何预算调整项")

        ctx.db.update_task(
            task_id, extra_context=extra, engine_overrides=eng_overrides
        )
        desc = "，".join(changes)
        ctx.db.add_event(
            task_id,
            "BUDGET_RAISED",
            f"人工调整本任务预算：{desc}",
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
        }

    # ---------- 重试、中止与取消 ----------
    @app.post("/api/tasks/{task_id}/retry")
    def retry_task(task_id: int, req: RetryStageRequest) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        if ctx.runner.is_running(task_id):
            raise HTTPException(status_code=409, detail="任务正在执行中")
        target = req.stage or task.get("current_stage") or "intake"
        ctx.db.add_event(
            task_id,
            "STAGE_RETRY",
            f"人工触发从阶段 [{target}] 重跑",
            {"feedback": req.feedback, "resume_session": req.resume_session},
        )
        ctx.runner.retry_from_stage(
            task_id,
            stage=target,
            feedback=req.feedback,
            resume_session=req.resume_session,
        )
        return {"ok": True, "stage": target}

    @app.post("/api/tasks/{task_id}/stop")
    def stop_task(task_id: int) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        stopped = ctx.runner.stop_task(task_id)
        if not stopped:
            for r in ctx.db.list_step_runs(task_id):
                if r.get("status") == "RUNNING":
                    ctx.db.finish_step_run(
                        r["id"],
                        status="FAILED",
                        exit_code=130,
                        summary="进程已失联，人工复位中止",
                    )
            ctx.db.update_task(
                task_id,
                status=TaskStatus.FAILED.value,
                error_message="已被人工中止/复位，可直接点重跑",
            )
            ctx.db.add_event(task_id, "TASK_STOPPED", "人工复位了未存活的运行状态")
            ctx.runner._publish_state(task_id)
            return {"ok": True, "mode": "reset"}
        ctx.db.add_event(task_id, "TASK_STOP_REQUESTED", "人工触发中止当前正在运行的步骤")
        return {"ok": True, "mode": "signaled"}

    @app.post("/api/tasks/{task_id}/cancel")
    def cancel_task(task_id: int) -> Dict[str, Any]:
        task = ctx.db.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail=f"未找到任务 #{task_id}")
        if ctx.runner.is_running(task_id):
            raise HTTPException(
                status_code=409, detail="任务正在运行，请先点中止再取消"
            )
        if task.get("repo_slot"):
            ctx.db.release_repo_slot(task["repo_slot"], task_id=task_id)
        ctx.db.update_task(task_id, status=TaskStatus.CANCELLED.value)
        ctx.db.add_event(task_id, "TASK_CANCELLED", "任务已取消并释放仓库锁")
        ctx.runner._publish_state(task_id)
        return {"ok": True}

    return app


app = create_app()
