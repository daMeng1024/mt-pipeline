"""合并核验、个人群通知、ODC 防重提单与定时任务启停。不修改 MR。"""
from __future__ import annotations

import copy
import re
from datetime import datetime, timedelta
from pathlib import Path

from mt_pipeline.release_reply import (
    WorkChatUnavailable, jobs_started, read_reply_receipt, reply_digest,
    send_block_notice, send_reply, send_work_message, sql_summary, ticket_text,
)
from mt_pipeline.release_deployment import verify_handler, verify_registration
from mt_pipeline.odc_client import FAILED_STATUSES, SUCCEEDED_STATUSES, TERMINAL_STATUSES, status_label
from mt_pipeline.release_odc import (
    apply_strategy, approved_batch_plan, needs_ticket_poll, refresh_tickets, register_sql,
    submission_plan, submit_after_merge, ticket_notice_due, ticket_views,
)
from mt_pipeline.sql_risk import build_sql_release_plan, make_ep_mysql_query_runner, remaining_release_todos
from mt_pipeline.workspace import stamp_markdown_updated_at
from mt_pipeline.xxl_job import ENVS, ROUTES, SHANGHAI, TIME, FollowupError, XxlAdmin, parse_job


RETRIED = "失败，重跑后成功"


def shanghai_now():
    return datetime.now(SHANGHAI).replace(tzinfo=None, microsecond=0)


def plan_hashes(co, zid, plan):
    return {e: co._sql_odc_fingerprint(zid, e, plan.build_sql_for_env(e, pending_only=False))
            for e in plan.envs_with_sql(pending_only=False)}


def ticket_list(rel):
    by_id = {}
    for tk in rel.get("odc_tickets") or []:
        for fid, url in zip(tk["flow_instance_ids"], tk["ticket_urls"]):
            by_id[int(fid)] = {"id": int(fid), "url": url, "status": "已提交"}
    if not by_id:
        for f in rel.get("existing_odc_flows") or []:
            if f.get("url") and (f.get("succeeded") or f.get("in_flight")):
                by_id[int(f["id"])] = {k: f[k] for k in ("id", "url", "status")}
    return list(by_id.values())


def first_run_open(s, job, now):
    """首次运行是否还没有定论。失败后一天内继续看重跑结果，只更新显示，不再告警。"""
    if not s.get("started_at") or not job["running"]:
        return False
    if job.get("first") == "失败":
        return now < datetime.fromisoformat(s["started_at"]) + timedelta(days=1)
    return job.get("first") not in ("成功", RETRIED)


def mr_key(m):
    return m["project_path"], int(m["mr_iid"])


def needs_receipt(s, field):
    return (s.get(field) in ("发送中，勿重复发送", "发送结果待核实")
            and bool(s.get(field + "_attempt") or (field == "start_reply" and s.get("started_at"))))


def delivery_error(exc):
    # 仅展示本模块产生的受控错误或异常类型。网络异常文本可能含加签地址。
    return str(exc) if isinstance(exc, FollowupError) else f"发送异常（{type(exc).__name__}）"


def summary(s, *, links=False):
    result = [sql_summary(s)]
    for t in s["tickets"]:
        name = f"[ODC 工单 #{t['id']}]({t['url']})" if links else f"ODC #{t['id']}"
        info = [f"{name} · {status_label(t['status'])}"]
        if t.get("check_error"):
            info.append(t["check_error"])
        if t.get("notice"):
            info.append("状态通知" + t["notice"])
        if t["status"] in FAILED_STATUSES and s.get("auto_at"):
            info.append("定时任务保持暂停")
        result.append("，".join(info))
    if s.get("approved_batch"):
        result.append(f"定稿附件 · {s['approved_batch']['rows']} 条，按整批核验")
    spec = s["spec"]
    if spec.get("blocked"):
        result.append(spec["blocked"])
    elif spec:
        result.append(f"定时任务「{spec['name'] or '名称待确认'}」 · {spec['handler']} · "
                      f"{ROUTES[spec['route']]} · 北京时间每天 {spec['time'] or '待确认'}")
        for e, job in s["jobs"].items():
            text = f"{e.upper()} #{job['id']} " + ("已开启" if job["running"] else "已暂停")
            if job.get("next") and job["running"]:
                text += f"，下次执行 {job['next']}"
            if job.get("first"):
                text += f"，首次运行{job['first']}"
            result.append(text)
        if s.get("auto_at") and not any(t["status"] in FAILED_STATUSES for t in s["tickets"]):
            result.append(f"计划于 {s['auto_at'][:16]}（北京时间）核验通过后开启，不立即触发")
        elif s.get("cancelled"):
            result.append("已取消自动开启")
    if not s.get("reply") and s.get("notify_on_merge") and not s.get("merged"):
        result.append("上线通知 · 等待全部 Master MR 合并")
    for field, label in (("reply", "上线通知"), ("start_reply", "定时任务开启通知")):
        if s.get(field):
            confirmed = s.get(field + "_confirmed_at")
            result.append(f"{label} · {s[field]}" + (f"（群消息时间 {confirmed}）" if confirmed else ""))
    if s.get("error"):
        result.append(s["error"])
    return result


def report_markdown(s):
    lines = [f"## #{s['zid']} 上线核验", "", f"核验时间 {s['checked_at']}（北京时间）", ""]
    for mr in s["mrs"] + s.get("extra_mrs", []):
        status = "已合并" if mr.get("already_merged") else "待合并"
        lines.append(f"- [{mr['project_path']}!{mr['mr_iid']}]({mr['web_url']}) · {status}")
    lines.extend("- " + line for line in summary(s, links=True))
    for row in s.get("sql_rows", []):
        lines.append("- " + row)
    if s["todos"]:
        lines.extend(["", "**仍需人工确认**", ""] + ["- " + todo for todo in s["todos"]])
    lines.extend(["", "原始提单和转正记录可在「轨迹」查看。"])
    return "\n".join(lines)


class ReleaseFollowups:
    def __init__(self, coordinator, *, clock=shanghai_now, admin=XxlAdmin, query=make_ep_mysql_query_runner):
        self.co, self.clock, self.admin, self.query = coordinator, clock, admin, query

    def _save(self, s):
        # 发送前、每个环境写入后均落盘，进程重启不能丢失已配置的 ID 或回执占位。
        with self.co._state_lock:
            self.co._state.setdefault("release_followups", {})[str(s["tid"])] = copy.deepcopy(s)
            self.co._save_state()

    def _get(self, tid):
        with self.co._state_lock:
            s = copy.deepcopy(self.co._state.get("release_followups", {}).get(str(tid)) or {})
        # 旧版未合并时发过的是进度消息。已合并的历史记录以及结果不确定的发送均不重放。
        if s and "notify_on_merge" not in s:
            s["notify_on_merge"] = s.get("reply") == "已发送" and s.get("merged") is False
            if s["notify_on_merge"]:
                s["reply"] = ""
        if s:
            s.setdefault("alerted", s.get("error", ""))  # 旧记录里已有的错误不补发
        return s

    def _new(self, task, rel):
        todos = rel.get("non_sql_todos") or []
        # 只有新版本的正式上线记录授权自动提单，重启不追补历史待执行/已取消工单。
        deferred = rel.get("defer_odc") and rel["pending_sql_count"]
        tickets = ticket_list(rel)
        if deferred:
            tickets = [t for t in tickets if t["status"] not in SUCCEEDED_STATUSES]
        return dict(tid=task["id"], zid=str(task["zentao_id"]), kind=task["item_type"],
                    title=task["title"], mrs=rel.get("mrs") or [], source=rel.get("trigger_source", ""),
                    strategy=rel.get("execution_strategy"), scheduled=rel.get("scheduled_time_str"),
                    sql_count=rel["sql_count"], pending=rel["pending_sql_count"], sql_types=[],
                    hashes=rel.get("sql_hashes"), high_risk=rel.get("high_risk", False),
                    original_todos=todos, tickets=tickets, spec=parse_job(todos), jobs={},
                    odc_stage=("existing" if tickets else "waiting") if deferred else "",
                    reply="", notify_on_merge=False, error="", alerted="", auto_at="", configured=False, origin={}, todos=todos)

    def _publish(self, s, task, action):
        s["checked_at"] = str(self.clock())
        if not s["error"]:
            s["error"] = next((s[key]["error"] for key in ("reply_attempt", "start_reply_attempt")
                               if s.get(key, {}).get("error")), "")
        s["todos"] = remaining_release_todos(s["original_todos"], has_sql=bool(s["sql_count"]),
                                             managed_job=s["spec"].get("source", "") if s["configured"] else "")
        self._save(s)
        view = {k: s.get(k) for k in ("spec", "jobs", "configured", "auto_at", "cancelled",
                                     "checked_at", "reply", "start_reply", "reply_confirmed_at", "start_reply_confirmed_at",
                                     "error", "tickets", "started_at", "merged", "odc_stage")}
        view["batch_rows"] = (s.get("approved_batch") or {}).get("rows")
        view["tickets"] = ticket_views(s)
        view["summary"] = summary(s)
        view["can_reply"] = bool(s.get("merged") and not s["reply"])
        view["ddl"] = bool(s["pending"] and s.get("ddl_first", "DDL" in s["sql_types"]))

        def update(extra):
            rel = extra["master_release"]
            rel.update(pending_sql_count=s["pending"], non_sql_todos=s["todos"],
                       updated_at=s["checked_at"], followup=view, mrs=s["mrs"])
            if s.get("odc_stage"):
                rel.update(odc_stage=s["odc_stage"], sql_count=s["sql_count"], sql_hashes=s["hashes"],
                           execution_strategy=s["strategy"], scheduled_time_str=s.get("scheduled"),
                           high_risk=s["high_risk"], odc_tickets=s.get("odc_tickets", []))
            if s.get("merged") and not s["pending"]:
                rel["phase"] = "merged"
        self.co.db.mutate_extra_context(s["tid"], update)
        if (task.get("extra_context") or {}).get("planning_mode") == "openspec" and action not in ("cancel", "pause"):
            from mt_pipeline.spec_library import after_release
            after_release(self.co.db, self.co.config.paths.agent_workspace_root, s["tid"])
        if task.get("workspace_dir"):
            doc = Path(task["workspace_dir"]) / "docs" / "master-release.md"
            if doc.parent.is_dir():
                tmp = doc.with_suffix(".md.tmp")
                tmp.write_text(stamp_markdown_updated_at(report_markdown(s)), encoding="utf-8")
                tmp.replace(doc)
        if action != "tick" or s.get("last_event") != view["summary"]:
            self.co.db.add_event(s["tid"], "release_followup", "上线核验 · " + " / ".join(view["summary"]),
                                 {"action": action, "jobs": s["jobs"], "tickets": s["tickets"]})
            s["last_event"] = view["summary"]
            self._save(s)
            if self.co.event_bus:
                self.co.event_bus.publish(s["tid"], "state", {"task_id": s["tid"],
                                         "current_stage": "release", "status": task["status"]})
        return view

    def latest_plan(self, s, query, **options):
        """按禅道交付备注（没有则取 sql/pending）和生产现状重新整理本单 SQL。人工锁定的整批附件优先。"""
        task, ws = self.co._find_local_task_and_workspace(s["zid"], s["kind"])
        cfg = self.co.config.master_release
        if s.get("approved_batch"):
            return approved_batch_plan(ws, s["approved_batch"], query, cfg.default_schema)
        _, note = self.co._collect_zentao_delivery_note(item_type=s["kind"], zentao_id=s["zid"],
                                                       ws_dir=ws, author_names=["mengtian", "孟田"])
        plan = build_sql_release_plan(zentao_note_text=note, sql_pending_dir=ws / "sql/pending" if ws else None,
                                      prod_query=query, default_schema=cfg.default_schema, **options)
        apply_strategy(self.co, task, plan)
        return plan

    def _take_latest_sql(self, s, plan):
        """重新提 master 就是按最新 SQL 上线。还没有工单时直接换成新 SQL，已有工单的到「ODC 工单」页处理。"""
        if not plan or not plan.has_sql or s["tickets"] or s.get("odc_stage") == "submitting":
            return False
        hashes = plan_hashes(self.co, s["zid"], plan)
        if hashes == (s["hashes"] or {}):
            return False
        register_sql(self.co, s, plan, hashes, self.clock())
        return True

    def _verify(self, s, query, plan=None, *, task=None):
        s["merged"] = False
        if s["sql_count"]:
            plan = plan or self.latest_plan(s, query)
            hashes = plan_hashes(self.co, s["zid"], plan)
            if not s["hashes"]:
                # 旧台账没有完整指纹，必须与提交记录及其 ODC 工单号双重匹配。
                submitted = self.co._state.get("submitted_odc_fingerprints", {})
                ids = {int(t["id"]) for t in s["tickets"]}
                if hashes and all(ids.intersection(map(int, submitted.get(fp, {}).get("flow_ids", [])))
                                  for fp in hashes.values()):
                    s["hashes"] = hashes
            changed = not hashes or hashes != s["hashes"] or s["sql_count"] != len(plan.items)
            # 新 SQL 在生产还没生效才需要处理，备注改写但 SQL 已全部生效的不算。
            s["sql_changed"] = changed and plan.has_pending_sql
            if changed:
                raise FollowupError("SQL 与本次上线记录不一致，请核对定稿，确认后在「ODC 工单」页重新提单")
            s["sql_types"] = list(dict.fromkeys("DDL" if i.is_ddl else "DML" for i in plan.items))
            s["sql_rows"] = [f"{i.stmt_type} `{i.table_name}` · " + " / ".join(
                env.upper() + (" 已生效" if env in i.executed_envs else " 待核实") for env in i.target_envs)
                for i in plan.items]
            s["pending"] = sum(not i.is_fully_executed for i in plan.items)
            # 新代码要用的结构得赶在更新前执行。删字段、改名相反，要等旧代码换掉。
            s["ddl_first"] = any(i.is_ddl and i.risk_level != "BREAKING" for i in plan.items if i.pending_envs)
        self._verify_mrs(s, task)
        return plan

    def _verify_mrs(self, s, task):
        # 保留原上线清单用于核对任务归属。后补 MR 单独记录，即使被关闭也不能当成已合并。
        watch = ((task or {}).get("extra_context") or {}).get("mr_watch") or {}
        tracked = {(m["project_path"], int(m["mr_iid"])): m for m in s["mrs"] + s.get("extra_mrs", [])}

        def include(project, mr):
            if not project or not mr.get("iid"):
                raise FollowupError("未能确认全部 Master MR 的仓库和编号")
            key = (project, int(mr["iid"]))
            if key not in tracked:
                extra = dict(project_path=project, mr_iid=key[1], web_url=mr.get("web_url", ""), already_merged=False)
                s.setdefault("extra_mrs", []).append(extra)
                tracked[key] = extra

        for mr in watch.get("mrs") or []:
            if mr.get("target") == "master":
                include(mr.get("project_path") or watch.get("project_path"), mr)
        for mr in tracked.values():
            info = self.co.gitlab.get_mr_fresh(mr["project_path"], mr["mr_iid"], wait_merge_check_sec=0)
            mr["already_merged"] = info.get("state") == "merged" and info.get("target_branch") == "master"
            mr["merged_at"] = info.get("merged_at")
        if not s["mrs"] or not all(m["already_merged"] for m in tracked.values()):
            return
        # 最终只读核验覆盖同单其他提交人。提单、转正和指派仍只操作本人 MR。
        if not s["reply"] or s.get("odc_stage") == "waiting" or (s["configured"] and not s.get("start_reply")):
            opened, _ = self.co._discover_target_master_mrs(
                s["zid"], local_task=task, author_username="", opened_only=True)
            for project, mr in opened:
                include(project, mr)
            if opened:
                return
        s["merged"] = True

    def _clients(self, s, query):
        return {e: self.admin(self.co.config, e, s["spec"], query) for e in ENVS}

    def _configure(self, s, query):
        verify_handler(self.co, s)
        clients = self._clients(s, query)
        # 两端都先查重，禁止接管来源不明或已启用的同名任务。
        for env, api in clients.items():
            old = s["jobs"].get(env)
            job = api.read(old["id"] if old else None)
            if job and (job["running"] or (not old and env not in s.get("creating", []))):
                raise FollowupError(f"{env.upper()} 已存在同名任务，请人工核对归属，未修改")
            if job:
                s["jobs"][env] = job
        for env, api in clients.items():
            if env not in s["jobs"]:
                if env in s.get("creating", []):
                    raise FollowupError(f"{env.upper()} 上次创建结果不确定，请先在调度中心核对")
                s.setdefault("creating", []).append(env)
                self._save(s)
                s["jobs"][env] = api.create_paused()
                self._save(s)
        s["configured"] = True
        self._save(s)

    def _after_merge(self, s, plan, action):
        if not s.get("merged"):
            return
        if s["configured"] and not s.get("cancelled") and not s.get("started_at") and not s.get("auto_at"):
            # 未合并时仅暂停建单。跨天合并不能在核验通过当天就自动启用。
            s["auto_at"] = str((self.clock() + timedelta(days=1)).replace(hour=9, minute=0, second=0, microsecond=0))
            self._save(s)
        submit = action in ("release", "tick") and s.get("odc_stage") == "waiting"
        if submit:
            plan = submission_plan(self.co, s, plan, self.clock())
        if self._waiting_for_notice(s):
            self._reply(s)
        if submit and s.get("reply") == "已发送":
            submit_after_merge(self.co, s, plan, self._save, self.clock())

    def _switch(self, s, query, running, *, deployed=False):
        if not s["configured"]:
            raise FollowupError("请先完成 EP、MX 暂停配置")
        clients = self._clients(s, query)
        if running:
            if not s.get("merged") or s["pending"] or s.get("odc_stage") in ("waiting", "submitting") or any(
                    t["status"] not in SUCCEEDED_STATUSES for t in s["tickets"]):
                raise FollowupError("Master 未全部合并或 SQL / ODC 未全部核实，暂不开启")
            if not all(api.online() for api in clients.values()):
                raise FollowupError("生产执行器未全部在线，暂不开启")
            if not deployed:
                verify_registration(s, self.clock())
        original = {env: client.read(s["jobs"][env]["id"]) for env, client in clients.items()}
        changed, errors = [], []
        for env, client in clients.items():
            try:
                if running and not original[env]["running"]:
                    changed.append(env)
                s["jobs"][env] = client.switch(original[env]["id"], running)
                self._save(s)
            except Exception:
                errors.append(env)
                if running:
                    break
        if errors:
            failed_rollback = []
            for e in reversed(changed):
                try:
                    s["jobs"][e] = clients[e].switch(original[e]["id"], False)
                except Exception:
                    failed_rollback.append(e)
            detail = ("，暂停回退未确认 " + "/".join(failed_rollback)) if failed_rollback else ""
            raise FollowupError("启停未全部成功，请核对 " + "/".join(errors) + detail)
        s.update(auto_at="", started_at=str(self.clock()) if running else "", cancelled=not running)
        if running:
            s.setdefault("start_reply", "")
        self._save(s)

    def _inspect(self, s, query, *, check_first=False):
        for env, job in s["jobs"].items():
            api = self.admin(self.co.config, env, s["spec"], query)
            job.update(api.read(job["id"]))
            if not check_first or not first_run_open(s, job, self.clock()):
                continue
            if job.get("first") == "失败":
                if api.last_run(job["id"], s["started_at"]) == "成功":
                    job["first"] = RETRIED
            else:
                job["first"] = api.first_run(job["id"], s["started_at"])
                if job["first"] == "失败":
                    self._save(s)
                    send_work_message(self.co.config, s, "定时任务首次运行失败",
                                      f"#{s['zid']} {s['spec']['name']} {env.upper()} #{job['id']} 首次运行失败，请检查调度日志。")

    def _reply(self, s, *, started=False):
        if not s.get("merged"):
            return
        field = "start_reply" if started else "reply"
        if s.get(field) or (started and not jobs_started(s)):
            return
        # 先记录本次消息摘要。若进程在发送期间退出，下一轮先核对群记录。
        attempt = s.setdefault(field + "_attempt", {})
        attempt.update(at=str(self.clock()), digest=reply_digest(self.co.config, s, started))
        s[field] = "发送中，勿重复发送"
        self._save(s)
        try:
            send_reply(self.co.config, s, started=started)
        except WorkChatUnavailable as exc:
            s[field] = ""
            attempt["error"] = s["error"] = f"{delivery_error(exc)}，下轮重试"
        except Exception as exc:
            s[field] = "发送结果待核实"
            attempt["error"] = s["error"] = f"{delivery_error(exc)}，等待核对群记录"
        else:
            s[field] = "已发送"
            s.pop(field + "_attempt", None)
        self._save(s)

    def _reconcile_replies(self, s, *, allow_retry):
        for field in ("reply", "start_reply"):
            if not needs_receipt(s, field):
                continue
            started = field == "start_reply"
            attempt = s.get(field + "_attempt")
            # 旧版开启通知没有发送摘要，只允许按原开启时间和完整正文认领已有消息。
            since = attempt["at"] if attempt else s["started_at"]
            digest = attempt["digest"] if attempt else reply_digest(self.co.config, s, started)
            try:
                found = read_reply_receipt(self.co.config, s, started=started, since=since, digest=digest)
            except Exception:
                found = None
            if found:
                s[field] = "已发送"
                s[field + "_confirmed_at"] = found
                s.pop(field + "_attempt", None)
            elif (found == "" and allow_retry and attempt and not attempt.get("retried")
                  and self.clock() >= datetime.fromisoformat(since) + timedelta(minutes=5)
                  and reply_digest(self.co.config, s, started) == digest):
                # 完整记录中确认缺失且正文未变，只允许一次补发。仍走合并、启用及目标群校验。
                attempt["retried"] = True
                s[field] = ""
            else:
                s[field] = "发送结果待核实"
                continue
            self._save(s)

    @staticmethod
    def _waiting_for_notice(s):
        return bool(s.get("notify_on_merge") and s["mrs"] and not s["reply"])

    def _check_tickets(self, s, action):
        """工单独立于 SQL 核验。等待期间只查工单，全部成功后再核验生产效果。"""
        if not s["tickets"]:
            return False
        refresh_tickets(self.co, s, self.clock())
        if action != "tick" or not s.get("merged") or s["reply"] != "已发送":
            return False
        for ticket in s["tickets"]:
            if not ticket_notice_due(ticket):
                continue
            previous = ticket["reported_status"]
            text = ticket_text(s, ticket, previous, base_url=self.co.config.paths.zentao_base_url)
            # 自定义机器人不支持消息 UUID。发送前写入状态，超时或进程退出后不重发。
            ticket.update(reported_status=ticket["status"], notice="发送中，勿重复发送")
            self._save(s)
            try:
                send_work_message(self.co.config, s, f"ODC #{ticket['id']} {status_label(ticket['status'])}", text)
            except WorkChatUnavailable as exc:
                ticket.update(reported_status=previous, notice=f"未发送，稍后重试（{delivery_error(exc)}）")
            except Exception as exc:
                ticket["notice"] = f"发送结果待核实（{delivery_error(exc)}）"
            else:
                ticket["notice"] = "已发送"
            self._save(s)
        return any(t["status"] not in SUCCEEDED_STATUSES for t in s["tickets"])

    def _alert(self, s, previous):
        """自动核验卡住时通知一次，恢复后再卡住才会再发。

        没确认全部合并时，连续两轮是同一个错误才发，避免网络抖动刷屏。
        """
        error = s["error"]
        if not error:
            s["alerted"] = ""
        if not error or s["alerted"] == error or not (s.get("merged") or previous == error):
            return
        try:
            if s.get("merged"):
                send_work_message(self.co.config, s, "上线后核验需处理", f"#{s['zid']} {error}")
            else:
                send_block_notice(self.co.config, s, error)
        except WorkChatUnavailable:
            return  # 确认没发出去，下一轮再发
        except Exception:
            pass  # 结果不确定就不重发，台账里保留错误
        s["alerted"] = error

    def _join_mrs(self, s, mrs):
        """同一任务补了 MR 又提一次 master：接着原记录跟踪，不丢工单，新 MR 合并后再通知一次。"""
        known = {mr_key(m) for m in s["mrs"]}
        added = [m for m in mrs if mr_key(m) not in known]
        if not added:
            return False
        # 旧 MR 关掉重建时不再等它。仍打开或已合并的继续核对。
        kept = [m for m in s["mrs"] if m.get("already_merged") or self.co.gitlab.get_mr_fresh(
            m["project_path"], m["mr_iid"], wait_merge_check_sec=0).get("state") != "closed"]
        seen, keys = {mr_key(m) for m in s.get("extra_mrs", [])}, {mr_key(m) for m in added}
        s["mrs"] = kept + added
        s["extra_mrs"] = [m for m in s.get("extra_mrs", []) if mr_key(m) not in keys]
        if keys - seen:
            s.update(merged=False, reply="")
            s.pop("reply_attempt", None)
            s.pop("reply_confirmed_at", None)
        return True

    def load(self, tid, *, release=False):
        """核对仍是当时正式上线的那次交付，返回任务和上线记录。"""
        task = self.co.db.get_task(tid)
        rel = (task or {}).get("extra_context", {}).get("master_release") or {}
        if not self.co.config.master_release.enabled:
            raise FollowupError("未启用上线自动化")
        if not task or task["status"] != "DELIVERED" or not rel.get("ok") or rel.get("dry_run"):
            raise FollowupError("仅允许对已成功正式上线的交付记录执行后续操作")
        s = self._get(tid) or self._new(task, rel)
        same = s["zid"] == str(task["zentao_id"]) and s["kind"] == task["item_type"]
        if same and release and self._join_mrs(s, rel.get("mrs", [])):
            return task, s
        if not same or {mr_key(m) for m in s["mrs"]} != {mr_key(m) for m in rel.get("mrs", [])}:
            raise FollowupError("任务或上线 MR 已变更，未操作原定时任务")
        return task, s

    def run(self, tid, action, *, name="", daily="", route="", deployed=False, origin=None, plan=None):
        """调用者持有 coordinator._exec_lock。refresh 只读外部系统，不回复、不提单。"""
        task, s = self.load(tid, release=action == "release")
        if origin and not s.get("origin"):
            s["origin"] = {"account": origin.get("account")}
        due = bool(s.get("auto_at") and str(self.clock()) >= s["auto_at"])
        spec = s["spec"]
        if action == "configure" and not s["configured"]:
            if not spec or spec.get("blocked"):
                raise FollowupError("没有可自动配置的明确任务")
            if not re.fullmatch(TIME, daily) or not name.strip() or route not in ROUTES:
                raise FollowupError("请确认任务名称、路由和执行时间")
            if route == "SHARDING_BROADCAST" and spec["route"] != route:
                raise FollowupError("未明确支持分片，不能使用分片广播")
            if s.get("creating") and (spec["time"], spec["name"], spec["route"]) != (daily, name, route):
                raise FollowupError("已开始创建任务，不可更改配置")
            spec.update(time=daily, name=name.strip(), route=route)
        if action in ("release", "configure", "reply", "start"):
            s["notify_on_merge"] = True
        if action == "release":
            self._take_latest_sql(s, plan)
            s["source"] = task["extra_context"]["master_release"].get("trigger_source", s["source"])  # 台账按最近一次显示进度
            self._save(s)
        query = self.query()
        previous = s.get("error")
        found = ""
        s["error"] = ""
        try:
            if action in ("tick", "refresh"):
                self._reconcile_replies(s, allow_retry=action == "tick")
            if action in ("cancel", "pause"):
                s.update(auto_at="", cancelled=True)
                self._save(s)
                if action == "pause":
                    self._switch(s, query, False)
            elif self._check_tickets(s, action):
                # 未完成或失败的变更不得启动生产任务。
                pass
            elif (action == "tick" and not due and s.get("started_at") and not self._waiting_for_notice(s)
                  and s.get("odc_stage") != "waiting"):
                self._inspect(s, query, check_first=True)
                if s.get("start_reply") == "":
                    self._reply(s, started=True)
            else:
                plan = self._verify(s, query, plan, task=task)
                starting = action == "start" or (action == "tick" and due)
                if action in ("release", "configure") and spec and not s["configured"]:
                    if not spec.get("blocked") and spec.get("time") and spec.get("name"):
                        self._configure(s, query)
                elif not starting and s.get("jobs"):
                    self._inspect(s, query, check_first=action == "tick")
                if action != "refresh":
                    self._after_merge(s, plan, action)
                    # 本轮刚提了工单，到点的定时任务留到工单成功后再开启。
                    running = any(t["status"] not in TERMINAL_STATUSES for t in s["tickets"])
                    if starting and not (action == "tick" and running):
                        self._switch(s, query, True, deployed=action == "start" and deployed)
                    if s.get("start_reply") == "" and not self._waiting_for_notice(s):
                        self._reply(s, started=True)
        except Exception as exc:
            found = s["error"] = (str(exc) if isinstance(exc, FollowupError)
                                  else f"上线核验失败（{type(exc).__name__}），请重查")
        nxt = str(self.clock() + timedelta(minutes=5))
        if action == "refresh" and s.get("poll_at"):
            nxt = min(nxt, s["poll_at"])  # 手动刷新不能推迟下一次自动通知
        s["poll_at"] = min(nxt, s["auto_at"]) if s["auto_at"] and not due else nxt
        view = self._publish(s, task, action)
        if action == "tick" and (found or not s["error"]):
            self._alert(s, previous)
            self._save(s)
        return view

    def track_external(self, entry, plan, origin):
        """外部 MR 跟踪合并、通知与已登记的 ODC 提单，不创建或启停定时任务。"""
        tid = f"external/{entry['item_type']}/{entry['zentao_id']}"
        prior = self._get(tid)
        if not entry["mrs"]:
            return
        if prior:
            joined = self._join_mrs(prior, entry["mrs"])
            prior["source"] = entry.get("trigger_source", prior["source"])
            if self._take_latest_sql(prior, plan) or joined:
                self._check_external(prior, plan)
            else:
                self._save(prior)
            return
        task = dict(id=tid, **entry)
        rel = dict(copy.deepcopy(entry), pending_sql_count=sum(not i.is_fully_executed for i in plan.items),
                   sql_hashes=plan_hashes(self.co, entry["zentao_id"], plan),
                   high_risk=plan.high_risk)
        s = self._new(task, rel)
        s.update(spec={}, notify_on_merge=True, origin=origin or {})
        self._check_external(s, plan)

    def _check_external(self, s, plan=None):
        tick = plan is None
        previous, s["error"], found = s.get("error"), "", ""
        try:
            if plan is None:
                self._reconcile_replies(s, allow_retry=True)
            if not self._check_tickets(s, "release" if plan else "tick"):
                plan = self._verify(s, self.query(), plan)
                self._after_merge(s, plan, "tick")
        except Exception as exc:
            found = s["error"] = str(exc) if isinstance(exc, FollowupError) else f"外部 MR 上线核验失败（{type(exc).__name__}）"
        if tick and (found or not s["error"]):
            self._alert(s, previous)
        s["poll_at"] = str(self.clock() + timedelta(minutes=5))
        self._save(s)

    def tick(self):
        now = str(self.clock())
        with self.co._state_lock:
            keys = list(self.co._state.get("release_followups", {}))
        for tid in keys:
            with self.co._exec_lock:
                s = self._get(tid)
                waiting = self._waiting_for_notice(s) or needs_receipt(s, "reply") or s.get("odc_stage") == "waiting"
                watch_orders = needs_ticket_poll(s)
                if tid.startswith("external/"):
                    if now >= s.get("poll_at", "") and (waiting or watch_orders):
                        self._check_external(s)
                    continue
                due = bool(s.get("auto_at") and now >= s["auto_at"]
                           and not any(t["status"] in FAILED_STATUSES for t in s["tickets"]))
                first = any(first_run_open(s, job, self.clock()) for job in s["jobs"].values())
                notify = waiting or needs_receipt(s, "start_reply") or (s.get("start_reply") == "" and jobs_started(s))
                check_sql = s["pending"] and not s["tickets"]
                if now >= s.get("poll_at", "") and (due or first or check_sql or watch_orders or notify):
                    try:
                        self.run(int(tid), "tick")
                    except FollowupError:
                        # 某条记录被重新交付或删除，不影响其他任务到点检查。
                        continue
