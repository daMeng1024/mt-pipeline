"""ODC 工单页：汇总上线记录里的工单和 ODC 上本人手工提的工单，并处理“按最新 SQL 重新提单”。
交付时确认生产 SQL 执行方式的核对和记录也在这里。

上线记录（release_followups）仍是唯一事实源，由 ReleaseFollowups 每 5 分钟更新。
页面同步到的 ODC 列表只放内存、只用于显示，不改上线记录，也不影响状态变化通知。
"""
from __future__ import annotations

import copy
import hashlib
import json
import re
from contextlib import contextmanager
from datetime import datetime, timedelta
from typing import Literal

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from mt_pipeline.odc_client import FAILED_STATUSES, SUCCEEDED_STATUSES, TERMINAL_STATUSES, status_label
from mt_pipeline.release_odc import refresh_tickets, register_sql, sql_key, submitted_before
from mt_pipeline.sql_risk import ENV_LABELS, build_sql_release_plan
from mt_pipeline.xxl_job import SHANGHAI, FollowupError

GROUPS = {"attention": "需处理", "waiting": "待提单", "active": "进行中", "done": "已完成"}
STRATEGY_TEXT = {"AUTO": "审核通过后立即执行", "TIMER": "晚上定时执行", "MANUAL": "审核通过后手动执行"}
# 执行到一半才停下的状态，前面的语句可能已经生效。
HALF_DONE = {"EXECUTION_FAILED", "EXECUTION_ABNORMAL", "EXECUTION_EXPIRED", "ROLLBACK_FAILED"}


def _ids(tickets):
    return "、".join(f"#{t['id']}" for t in tickets)


def _labels(tickets):
    return "、".join(dict.fromkeys(status_label(t["status"]) for t in tickets))


def unmerged(s):
    return [f"{m['project_path'].split('/')[-1]}!{m['mr_iid']}"
            for m in s["mrs"] + s.get("extra_mrs", []) if not m.get("already_merged")]


def classify(s, now):
    """一次正式上线的工单进度 (分组, 状态, 下一步)，没有生产 SQL 时返回 None。工单页和上线台账共用。"""
    tickets, pending, stage = s["tickets"], s["pending"], s.get("odc_stage") or ""
    if not tickets and not s["sql_count"]:
        return None
    failed = [t for t in tickets if t["status"] in FAILED_STATUSES]
    running = [t for t in tickets if t["status"] not in TERMINAL_STATUSES]
    timer = (s.get("scheduled") or "") if s.get("strategy") == "TIMER" else ""
    job_waits = s.get("configured") and not s.get("started_at") and not s.get("cancelled")
    if stage == "submitting":
        return ("attention", "提单结果待核实",
                "先到 ODC 看有没有建单。「重新提单」会先查在途工单，有就接管跟踪，没有才补提")
    if s.get("sql_changed"):
        return "attention", "SQL 有变化", (
            f"{_ids(running)} 提交后 SQL 又改了。要用新 SQL，先在 ODC 撤销，再点「重新提单」" if running
            else "登记后 SQL 又改了，新的还没在生产生效。核对定稿后点「重新提单」")
    if failed and (pending or job_waits):
        if running:
            return "attention", _labels(failed), f"{_ids(running)} 还没走完，结束后才能重新提单"
        return ("attention", _labels(failed),
                "SQL 没有全部生效。核对原因后点「重新提单」" if pending
                else "生产已生效，但工单没成功，定时任务不会自动开启。点「重新提单」核对后继续")
    if running:
        label = _labels(running)
        if any(t["status"] == "WAIT_FOR_CONFIRM" for t in running):
            return "attention", label, "到 ODC 确认后才会继续执行"
        started = all(t["status"] in ("EXECUTING", "ROLLBACKING") for t in running)
        if timer and not started and now > datetime.fromisoformat(timer) + timedelta(minutes=10):
            return "attention", f"{label}，已过计划时间", f"原定 {timer[5:16]} 执行，还没有执行，请到 ODC 处理"
        if started:
            return "active", label, "执行完自动核验生产效果"
        if s.get("strategy") == "MANUAL":
            if any(t["status"] == "WAIT_FOR_EXECUTION" for t in running):
                return "attention", "等你手动执行", "已审核通过，到 ODC 点执行"
            return "active", label, "审核通过后，等你到 ODC 手动执行"
        if any(t["status"] in ("WAIT_FOR_EXECUTION", "APPROVED") for t in running):
            return "active", label, f"已审核通过，{timer[5:16]} 自动执行" if timer else "已审核通过，马上执行"
        return "active", label, f"{timer[5:16]} 前审核通过才赶得上这次执行" if timer else "审核通过后立即执行"
    if pending and (not tickets or stage == "waiting"):  # 旧工单成功后又登记了新 SQL，也是等待提单
        if s.get("error"):
            return "attention", "提单受阻", s["error"]
        if stage != "waiting":
            return "attention", "没有工单", "SQL 未核实生效，也没有登记自动提单。点「重新提单」按最新 SQL 处理"
        todo = unmerged(s)
        if todo:
            return "waiting", "等待合并", f"还差 {len(todo)} 个 Master MR：{'、'.join(todo)}。全部合并后自动提单"
        if s.get("reply") != "已发送":
            return "waiting", "等待上线通知", "MR 已全部合并，上线通知发送成功后自动提单"
        return "waiting", "即将提单", "MR 已全部合并，下一轮自动提单"
    if pending:
        return "done", "执行成功", f"有 {pending} 条 SQL 没法自动核实是否生效，请人工确认"
    return "done", "已生效", f"原工单{_labels(failed)}，生产核验已生效" if failed else "生产核验已全部生效"


def release_progress(s, now):
    """上线台账的真实进度。MR 转正不等于上线，要等合并和 SQL 都落地。"""
    todo = unmerged(s)
    if todo:
        return {"tone": "run", "label": "待合并", "hint": "、".join(todo)}
    ticket = classify(s, now)
    if ticket and ticket[0] != "done":
        return {"tone": "err" if ticket[0] == "attention" else "run", "label": "SQL " + ticket[1], "hint": ticket[2]}
    return {"tone": "on", "label": "已合并，SQL 已处理" if ticket else "已合并", "hint": ""}


def _clock_text(ms):
    return datetime.fromtimestamp(ms / 1000, SHANGHAI).strftime("%Y-%m-%d %H:%M:%S") if ms else ""


def _ticket_view(t, envs=""):
    status = t["status"]
    return dict(id=t["id"], url=t.get("url", ""), label=status_label(status), envs=envs,
                tone="err" if status in FAILED_STATUSES else "ok" if status in SUCCEEDED_STATUSES else "run",
                note=t.get("check_error", ""), checked_at=t.get("checked_at", ""))


def release_row(s, now, recent, synced_at):
    """一次正式上线一行。页面刚同步到的状态比上线记录新时，先按新状态显示。"""
    s = copy.deepcopy(s)
    just_done = False
    for t in s["tickets"]:
        live = recent.get(int(t["id"]))
        if live and t["status"] not in TERMINAL_STATUSES and synced_at > t.get("checked_at", ""):
            just_done = just_done or live["status"] in SUCCEEDED_STATUSES
            t.update(status=live["status"], checked_at=synced_at)
    info = classify(s, now)
    if not info:
        return None
    group, label, hint = info
    if just_done and group == "done":
        group, hint = "active", "刚执行成功，后台 5 分钟内核验生产效果"
    envs = {int(i): "、".join(e.upper() for e in t["env_keys"])
            for t in s.get("odc_tickets") or [] for i in t["flow_instance_ids"]}
    running = any(t["status"] not in TERMINAL_STATUSES for t in s["tickets"])
    key = str(s["tid"])
    return dict(
        key=key, task_id=int(key) if key.isdigit() else None, zid=s["zid"], title=s["title"], source="流水线",
        group=group, label=label, hint=hint, error=s.get("error", "") if s.get("error") != hint else "",
        ddl=bool(s["pending"] and s.get("ddl_first", "DDL" in (s.get("sql_types") or []))),
        sql_count=(s.get("approved_batch") or {}).get("rows") or s["sql_count"], pending=s["pending"],
        sql_types=s.get("sql_types") or [], sql_rows=s.get("sql_rows") or [],
        strategy=s.get("strategy") or "", scheduled=s.get("scheduled") or "",
        tickets=[_ticket_view(t, envs.get(int(t["id"]), "")) for t in s["tickets"]],
        replaced=[_ticket_view(t) for t in s.get("superseded_tickets", [])],
        can_resubmit=not running and group != "done",
        at=max([t.get("checked_at", "") for t in s["tickets"]] + [""]) or s.get("checked_at", ""))


def sql_items(plan):
    return [dict(type=i.stmt_type, table=i.table_name, source=i.source, risk=i.risk_reason, level=i.risk_level, envs=[
        dict(env=e.upper(), done=e in i.executed_envs,
             note=i.executed_envs.get(e) or i.partial_conflict_envs.get(e) or "待执行")
        for e in i.target_envs]) for i in plan.items]


def manual_row(t, tasks):
    """没有对应上线记录的工单，多为手工在 ODC 提交。只展示，失败也不计入“需处理”。"""
    status = t["status"]
    running = status not in TERMINAL_STATUSES
    found = re.match(r"\s*#?(\d{5})(?!\d)", t["description"])
    zid = found[1] if found else ""
    timer = _clock_text(t["execution_ms"])
    return dict(
        key=f"odc/{t['id']}", task_id=(tasks.get(zid) or {}).get("id"), zid=zid, title=t["description"], source="ODC",
        group="active" if running else "done", label=status_label(status),
        hint=f"{timer[5:16]} 执行" if running and timer else "", error="", ddl=False, sql_count=0, pending=0,
        sql_types=[], sql_rows=[], strategy=t["strategy"] or "", scheduled=timer, tickets=[_ticket_view(t)],
        replaced=[], can_resubmit=False, at=_clock_text(t["complete_ms"] or t["create_ms"]))


class OdcTicketDesk:
    def __init__(self, coordinator):
        self.co = coordinator
        self._recent, self._synced_at, self._sync_error = {}, "", ""

    @property
    def followups(self):
        return self.co.followups

    def _now(self):
        return self.followups.clock()

    def _sync(self):
        try:
            rows = self.co._odc_client_factory().list_recent_flow_instances()
        except Exception as exc:
            self._sync_error = f"ODC 同步失败，先显示后台记录：{str(exc)[:160]}"
        else:
            self._recent, self._synced_at, self._sync_error = {t["id"]: t for t in rows}, str(self._now()), ""

    def overview(self, *, sync=False):
        cfg = self.co.config.odc
        configured = bool(cfg.enabled and cfg.username and cfg.password)
        if sync and configured:
            self._sync()
        with self.co._state_lock:
            records = copy.deepcopy(list(self.co._state.get("release_followups", {}).values()))
        now, recent = self._now(), self._recent
        rows = [r for r in (release_row(s, now, recent, self._synced_at) for s in records) if r]
        known = {int(t["id"]) for s in records for t in s["tickets"] + s.get("superseded_tickets", [])}
        tasks = {}
        for t in self.co.db.list_tasks(limit=200) if recent else []:
            if t.get("status") != "CANCELLED":
                tasks.setdefault(str(t.get("zentao_id")), t)
        rows += [manual_row(t, tasks) for i, t in recent.items() if i not in known]
        rows.sort(key=lambda r: r["at"], reverse=True)
        return dict(
            groups=[dict(key=k, label=label, rows=[r for r in rows if r["group"] == k][:40])
                    for k, label in GROUPS.items()],
            attention=sum(r["group"] == "attention" for r in rows),
            synced_at=self._synced_at, sync_error=self._sync_error, configured=configured,
            web_url=f"{cfg.base_url.rstrip('/')}/#/task" if cfg.base_url else "")

    @contextmanager
    def _exclusive(self, key):
        """与自动上线、轮询提单共用一把锁，避免同一份 SQL 被两边同时提单。"""
        if not self.co._exec_lock.acquire(timeout=20):
            raise FollowupError("上线任务正在执行，请稍后再试")
        try:
            if key.isdigit() and self.co.runner and self.co.runner.is_running(int(key)):
                raise FollowupError("任务正在运行，请稍后再试")
            yield
        finally:
            self.co._exec_lock.release()

    def _draft(self, key):
        """重新提单前的完整核对，只读、不落盘。"""
        co, now = self.co, self._now()
        s = self.followups.load(int(key))[1] if key.isdigit() else self.followups._get(key)
        if not s:
            raise FollowupError("没有找到这条上线记录")
        mr, odc = co.config.master_release, co.config.odc
        if not (odc.enabled and odc.username and odc.password):
            raise FollowupError("ODC 未启用或凭据不完整")
        refresh_tickets(co, s, now)
        plan = self.followups.latest_plan(
            s, self.followups.query(), row_counter=co._row_counter, small_table_max_rows=mr.small_table_max_rows,
            schedule_hour=mr.schedule_hour, schedule_minute=mr.schedule_minute)
        hashes = {e: co._sql_odc_fingerprint(s["zid"], e, plan.build_sql_for_env(e, pending_only=False))
                  for e in plan.envs_with_sql(pending_only=False)}
        same = hashes == (s["hashes"] or {})
        try:
            related = co._odc_client_factory().find_related_flow_instances(s["zid"], strict=True)
        except Exception:
            raise FollowupError("暂时查不到 ODC 工单，无法确认有没有在途工单，请稍后再试") from None

        mine = {int(t["id"]) for t in s["tickets"]}
        running = [t for t in s["tickets"] if t["status"] not in TERMINAL_STATUSES]
        failed = [t for t in s["tickets"] if t["status"] in FAILED_STATUSES]
        done = [t for t in s["tickets"] if t["status"] in SUCCEEDED_STATUSES]
        adopt = [f for f in related if f["in_flight"] and int(f["id"]) not in mine]
        gone = {int(t["id"]) for t in failed + s.get("superseded_tickets", [])}
        _, before = submitted_before(co, s["zid"], plan, hashes)
        held = {e: v for e, v in before.items() if v and not gone.issuperset(map(int, v["flow_ids"]))}
        envs = [e for e in before if e not in held]
        dml = any(not i.is_ddl for i in plan.items if i.pending_envs)
        with co._state_lock:
            tracked = {int(i) for v in co._state.get("submitted_odc_fingerprints", {}).values() for i in v["flow_ids"]}

        blockers, warnings = [], list(plan.warnings)
        if running:
            blockers.append(f"{_ids(running)} 还是「{_labels(running)}」，请先在 ODC 撤销，或等它结束")
        if not plan.has_sql:
            blockers.append("禅道交付备注的【相关SQL】和工作区 sql/pending 里都没有可执行的 SQL")
        if plan.partial_conflicts():
            blockers.append("生产只生效了一部分，直接提单会报错：" + "；".join(plan.partial_conflicts()))
        if before and not envs and not running:
            blockers.append("同一份 SQL 已有执行成功的工单，不能重复执行。确认没生效的话请到 ODC 手工处理")
        elif same and dml and any(int(t["id"]) not in tracked for t in done):
            blockers.append(f"{_ids(done)} 已执行成功，其中的数据变更没法自动核实，不能重复提单，请人工核对")
        elif done and dml and not same:
            warnings.append(f"{_ids(done)} 已执行成功。这次会执行下面的全部 SQL，请确认没有重复的数据变更")
        if dml and any(t["status"] in HALF_DONE for t in failed):
            warnings.append("原工单执行到一半失败，前面的语句可能已经生效，请先看 ODC 的执行记录")

        todo = unmerged(s)
        if not plan.has_pending_sql:
            summary = "生产已全部生效，不用再提单。确认后结束跟踪"
        elif adopt:
            summary = f"ODC 上已有在途工单 {_ids(adopt)}。确认后接管跟踪，不再新建"
        else:
            target = "、".join(ENV_LABELS.get(e, e) for e in envs)
            summary = f"向{target}提交新工单" + (f"。还差 {'、'.join(todo)} 合并，合并后自动提交" if todo else "")
        sql = {e: plan.build_sql_for_env(e) for e in envs}
        digest = hashlib.sha256(json.dumps([hashes, sql], sort_keys=True).encode()).hexdigest()
        return s, plan, hashes, dict(
            key=key, zid=s["zid"], title=s["title"], summary="" if blockers else summary, blockers=blockers,
            warnings=warnings,
            changed=not same, fingerprint=digest, new_ticket=bool(plan.has_pending_sql and not adopt),
            strategy=plan.execution_strategy, scheduled=plan.scheduled_time_str,
            items=sql_items(plan),
            sql=[dict(env=ENV_LABELS.get(e, e), text=text[:20000]) for e, text in sql.items()])

    def preview(self, key):
        with self._exclusive(key):
            return self._draft(key)[3]

    def resubmit(self, key, fingerprint, strategy=""):
        """确认时重新核对一遍，SQL 或生产状态变了就作废。登记后走原有的合并、通知、防重和提单流程。"""
        with self._exclusive(key):
            s, plan, hashes, view = self._draft(key)
            if view["blockers"]:
                raise FollowupError("；".join(view["blockers"]))
            if view["fingerprint"] != fingerprint:
                raise FollowupError("SQL 或生产状态已变化，请重新核对后再确认")
            register_sql(self.co, s, plan, hashes, self._now(), strategy=strategy if plan.has_pending_sql else "")
            self.followups._save(s)
            if key.isdigit():
                self.co.db.add_event(int(key), "odc_resubmit", "按最新 SQL 重新登记提单 · " + view["summary"],
                                     {"replaced": [t["id"] for t in s.get("superseded_tickets", [])]})
                error = self.followups.run(int(key), "tick", plan=plan)["error"]
            else:
                self.followups._check_external(s, plan)
                error = s["error"]
        return dict(self.overview(), error=error)


    def _delivery_plan(self, task, note, **checks):
        """按交付草稿里的禅道备注（没写 SQL 时取 sql/pending）整理本单 SQL，只读。"""
        mr = self.co.config.master_release
        _, ws = self.co._find_local_task_and_workspace(str(task["zentao_id"]), task["item_type"])
        return build_sql_release_plan(
            zentao_note_text=note, sql_pending_dir=ws / "sql/pending" if ws else None,
            small_table_max_rows=mr.small_table_max_rows, schedule_hour=mr.schedule_hour,
            schedule_minute=mr.schedule_minute, default_schema=mr.default_schema, **checks)

    def delivery_sql(self, task_id, note):
        """交付前列出本单 SQL 和建议的执行方式，供人工确认。查生产行数和生效情况，不提单。"""
        task = self.co.db.get_task(task_id)
        if not task:
            raise FollowupError("没有找到这个任务")
        plan = self._delivery_plan(task, note)
        # 逐条核验是否已生效很慢。语句很多时只查表行数，生效情况留到上线时再核验。
        query = self.followups.query() if len(plan.items) <= 30 else None
        plan = self._delivery_plan(task, note, prod_query=query, row_counter=self.co._row_counter)
        sure = (task.get("extra_context") or {}).get("sql_strategy") or {}
        same = sure.get("key") == sql_key(plan)
        return dict(key=sql_key(plan), count=sum(not i.is_fully_executed for i in plan.items),
                    suggested=plan.execution_strategy,
                    strategy=sure["strategy"] if same and plan.has_pending_sql else plan.execution_strategy,
                    night=f"{self.co.config.master_release.schedule_hour:02d}:{self.co.config.master_release.schedule_minute:02d}",
                    warnings=plan.warnings + plan.partial_conflicts(), items=sql_items(plan))

    def confirm_delivery(self, task, note, strategy):
        """记下交付时选的执行方式和对应的 SQL。上线时 SQL 没变就照用，返回给事件记录用的说明。"""
        plan = self._delivery_plan(task, note)
        if not plan.has_sql:
            return ""
        choice = dict(strategy=strategy, key=sql_key(plan), at=str(self._now()))
        self.co.db.mutate_extra_context(task["id"], lambda extra: extra.update(sql_strategy=choice))
        return STRATEGY_TEXT[strategy]


class DeliverySqlRequest(BaseModel):
    task_id: int
    note: str = Field(default="", max_length=200_000)


class PreviewRequest(BaseModel):
    key: str = Field(min_length=1, max_length=80)


class ResubmitRequest(PreviewRequest):
    fingerprint: str = Field(min_length=64, max_length=64)
    strategy: Literal["", "AUTO", "TIMER", "MANUAL"] = ""


def build_odc_router(desk: OdcTicketDesk) -> APIRouter:
    router = APIRouter(prefix="/api/odc", tags=["odc"])

    @router.get("/tickets")
    def tickets(sync: bool = False):
        return desk.overview(sync=sync)

    @router.post("/delivery-sql")
    def delivery_sql(req: DeliverySqlRequest):
        try:
            return desk.delivery_sql(req.task_id, req.note)
        except FollowupError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @router.post("/tickets/preview")
    def preview(req: PreviewRequest):
        try:
            return desk.preview(req.key)
        except FollowupError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    @router.post("/tickets/resubmit")
    def resubmit(req: ResubmitRequest):
        try:
            return desk.resubmit(req.key, req.fingerprint, req.strategy)
        except FollowupError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    return router
