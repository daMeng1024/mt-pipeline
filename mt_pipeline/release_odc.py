"""正式上线先登记 SQL，全部 Master MR 合并后由上线轮询器核验并提单。"""
from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, replace
from pathlib import Path

from mt_pipeline.odc_client import FAILED_STATUSES, TERMINAL_STATUSES, status_label
from mt_pipeline.sql_risk import (
    SqlItem, SqlReleasePlan, _normalize_sql_fingerprint, compute_next_schedule_time, use_strategy,
)
from mt_pipeline.xxl_job import ENVS, SHANGHAI, FollowupError

# 立即、晚上定时、人工手动执行，越靠后越谨慎
CAUTION = ("AUTO", "TIMER", "MANUAL")


def ticket_views(state):
    return [dict(t, label=status_label(t["status"]), terminal=t["status"] in TERMINAL_STATUSES,
                 failed=t["status"] in FAILED_STATUSES) for t in state.get("tickets", [])]


def ticket_notice_due(ticket):
    return ticket.get("reported_status", ticket["status"]) != ticket["status"]


def needs_ticket_poll(state):
    # 刷新页面只更新观察值，终态也要等自动轮询把最后一次变化通知出去。
    return any(t["status"] not in TERMINAL_STATUSES or (state.get("reply") == "已发送" and ticket_notice_due(t))
               for t in state["tickets"])


def refresh_tickets(co, state, now):
    """分单查询，查不到时保留上次可信状态，不能把接口故障当成业务失败。"""
    client = None
    for ticket in state["tickets"]:
        previous = ticket["status"]
        if previous in TERMINAL_STATUSES:
            continue
        try:
            client = client or co._odc_client_factory()
            current = client.get_flow_instance(ticket["id"], zentao_id=state["zid"])
        except Exception:
            ticket["check_error"] = "本次未查到可信状态，稍后再查"
            continue
        # 首次读到创建/审核中只记基线。首次读到执行结果时仍然要通知。
        if previous in {"已提交", "状态待核实"} and current["status"] in {"CREATED", "APPROVING"}:
            previous = current["status"]
        ticket.setdefault("reported_status", previous)
        if current["status"] != ticket["status"]:
            ticket.pop("notice", None)
        ticket.update(current, checked_at=str(now))
        ticket.pop("check_error", None)


def approved_batch_plan(workspace, batch, query, schema):
    """人工确认替换的整批 DML 与只读核验附件成对锁定。只接受本地台账指定的文件。"""
    root = (Path(workspace) / "sql").resolve()

    def read(name, directory):
        path = (directory / batch[name]).resolve()
        if path.parent != directory or path.suffix != ".sql":
            raise FollowupError("定稿附件路径异常，未提单")
        data = path.read_bytes()
        if hashlib.sha256(data).hexdigest() != batch[name + "_sha256"]:
            raise FollowupError("定稿附件已变更，未提单")
        return data.decode("utf-8")

    sql = read("dml", root / "pending")
    check = read("check", root)
    # 核验附件每个目标键返回一行 result，只有全量匹配才算该库已生效。
    check = "\n".join(line for line in check.splitlines() if not line.lstrip().startswith("--")).strip().rstrip(";")
    if not check.upper().startswith("SELECT ") or not batch["rows"]:
        raise FollowupError("缺少定稿核验查询，未提单")
    item = SqlItem(sql=sql, stmt_type="DML", table_name=batch["table"], schema_name=schema,
                   source=batch["dml"], risk_reason="按人工确认的整批 DML 提交")
    for env in ENVS:
        rows = query(env, schema, f"SELECT COUNT(*) AS n, SUM(result='OK') AS matched FROM ({check}) verified")
        if not rows or int(rows[0]["n"]) != batch["rows"]:
            raise FollowupError(f"{env.upper()} 核验结果不完整，未提单")
        if int(rows[0]["matched"]) == batch["rows"]:
            item.executed_envs[env] = "定稿全部核验通过"
    return SqlReleasePlan(items=[item], execution_strategy=(
        "ALREADY_EXECUTED" if item.is_fully_executed else batch["strategy"]))


def sql_key(plan):
    """判断两次整理出来的是不是同一份 SQL。只看语句和目标库，忽略空白和说明文字。"""
    items = sorted([sorted(i.target_envs), _normalize_sql_fingerprint(i.sql)] for i in plan.items)
    return hashlib.sha256(json.dumps(items).encode()).hexdigest()


def apply_strategy(co, task, plan, override=""):
    """执行方式的优先级：这次手动指定，其次交付时确认过的，最后才是规则建议。

    确认之后 SQL 又变了，取确认值和规则建议里更谨慎的一个，不能拿旧的确认放行新 SQL。
    """
    if not plan.has_pending_sql:
        return
    strategy = override
    sure = ((task or {}).get("extra_context") or {}).get("sql_strategy")
    if sure and not override:
        strategy = sure["strategy"] if sure["key"] == sql_key(plan) else max(
            sure["strategy"], plan.execution_strategy, key=CAUTION.index)
    if strategy:
        cfg = co.config.master_release
        use_strategy(plan, strategy, hour=cfg.schedule_hour, minute=cfg.schedule_minute)


def submission_plan(co, state, plan, now):
    """执行策略沿用确认值，定时执行时间按实际合并后提单时刻重算。"""
    if plan.partial_conflicts():
        raise FollowupError("生产 SQL 存在部分生效冲突，未提单")
    if not plan.has_pending_sql:
        state["odc_stage"] = "verified"
        return plan
    strategy = state["strategy"]
    if strategy not in CAUTION:
        raise FollowupError("未确认 ODC 执行策略，未提单")
    ms, at = None, ""
    if strategy == "TIMER":
        cfg = co.config.master_release
        ms, at = compute_next_schedule_time(now.replace(tzinfo=SHANGHAI), hour=cfg.schedule_hour,
                                            minute=cfg.schedule_minute)
    state["scheduled"] = at
    return replace(plan, execution_strategy=strategy, scheduled_time_ms=ms, scheduled_time_str=at)


def submitted_before(co, zid, plan, hashes):
    """各环境待执行 SQL 的指纹，以及为它提过单的记录。

    同一次交付可能部分生效，完整 SQL 或剩余 SQL 提过单都算，不能把缩水后的 SQL 当作一份新的提单授权。
    """
    prints = {e: co._sql_odc_fingerprint(zid, e, plan.build_sql_for_env(e)) for e in plan.envs_with_sql()}
    with co._state_lock:
        known = co._state.get("submitted_odc_fingerprints", {})
        return prints, {e: known.get(hashes[e]) or known.get(fp) for e, fp in prints.items()}


def register_sql(co, state, plan, hashes, now, *, strategy=""):
    """按最新 SQL 重新登记，等待提单。调用方已确认没有在途工单，提单仍走 submit_after_merge 的全部核验。

    失败、取消的旧单移入 superseded_tickets 并解除防重，执行成功的旧单继续占用原指纹，不会重复执行。
    """
    old = [t for t in state["tickets"] if t["status"] in FAILED_STATUSES]
    state["tickets"] = [t for t in state["tickets"] if t not in old]
    state.setdefault("superseded_tickets", []).extend(dict(t, replaced_at=str(now)) for t in old)
    gone = {int(t["id"]) for t in state["superseded_tickets"]}
    state["odc_tickets"] = [t for t in state.get("odc_tickets", []) if not gone.issuperset(t["flow_instance_ids"])]
    with co._state_lock:
        ledger = co._state.get("submitted_odc_fingerprints", {})
        for key in [k for k, v in ledger.items()
                    if k.startswith(f"{state['zid']}:") and gone.issuperset(map(int, v["flow_ids"]))]:
            del ledger[key]
    state.update(
        hashes=hashes, sql_count=len(plan.items), pending=sum(not i.is_fully_executed for i in plan.items),
        sql_types=[], sql_changed=False, strategy=strategy or plan.execution_strategy, scheduled="",
        high_risk=plan.high_risk,
        odc_stage="waiting" if plan.has_pending_sql else "verified" if plan.has_sql else "", error="")


def submit_after_merge(co, state, plan, save, now):
    """调用方持有 _exec_lock。只处理明确登记的正式批次，旧工单和不确定的提交不自动重试。"""
    mrs = state["mrs"] + state.get("extra_mrs", [])
    if (state.get("odc_stage") != "waiting" or not state.get("merged") or not mrs
            or not all(m.get("already_merged") for m in mrs) or not plan or not plan.has_pending_sql):
        return
    cfg = co.config.odc
    if not cfg.enabled or not cfg.username or not cfg.password:
        raise FollowupError("ODC 未启用或凭据不完整，未提单")
    client = co._odc_client_factory()
    existing = client.find_related_flow_instances(state["zid"], strict=True)
    active = [f for f in existing if f.get("in_flight")]
    if active:
        state["tickets"] = [{k: f[k] for k in ("id", "url", "status")} for f in active]
        state["odc_stage"] = "existing"
        save(state)
        return

    fingerprints, previous = submitted_before(co, state["zid"], plan, state["hashes"])
    pending = [e for e, entry in previous.items() if not entry]
    tickets = {t["id"]: t for t in state["tickets"]}
    for entry in previous.values():
        if entry:
            for fid, url in zip(entry["flow_ids"], entry["urls"]):
                tickets[int(fid)] = dict(id=int(fid), url=url, status="状态待核实")
    state["tickets"] = list(tickets.values())
    if not pending:
        state["odc_stage"] = "existing"
        save(state)
        return

    dbs = client.list_databases()
    targets = {}
    for env in pending:
        target = cfg.targets.get(env)
        if not target or not target.enabled:
            raise FollowupError(f"未启用 {env.upper()} ODC 生产库，未提单")
        targets[env] = client.resolve_database(
            env, explicit_database_id=target.database_id, explicit_project_id=target.project_id,
            schema_name=target.schema_name, keywords=target.keywords, cached_databases=dbs)
    # 发送前持久化。即使分库提单中途超时或进程退出，也不会再创建一批工单。
    state["odc_stage"] = "submitting"
    save(state)
    try:
        results = client.submit_sql_plan(
            plan, zentao_id=state["zid"], title=state["title"], resolved_targets=targets,
            ticket_mode=cfg.ticket_mode, error_strategy=cfg.error_strategy, timeout_hours=cfg.timeout_hours,
            generate_rollback_plan=cfg.generate_rollback_plan)
        if (not results or {e for t in results for e in t.env_keys} != set(pending)
                or any(not t.flow_instance_ids or len(t.flow_instance_ids) != len(t.ticket_urls) for t in results)):
            raise FollowupError("未取得完整的 ODC 工单编号")
    except Exception:
        raise FollowupError("ODC 提交结果待核实，请查工单记录，未自动重复提单") from None

    with co._state_lock:
        ledger = co._state.setdefault("submitted_odc_fingerprints", {})
        for ticket in results:
            for env in ticket.env_keys:
                entry = dict(flow_ids=ticket.flow_instance_ids, urls=ticket.ticket_urls,
                             strategy=ticket.execution_strategy, at=str(now))
                ledger[fingerprints[env]] = ledger[state["hashes"][env]] = entry
            for fid, url in zip(ticket.flow_instance_ids, ticket.ticket_urls):
                tickets[int(fid)] = dict(id=int(fid), url=url, status="已提交")
    state.update(odc_stage="submitted", tickets=list(tickets.values()),
                 odc_tickets=state.get("odc_tickets", []) + [asdict(t) for t in results])
    save(state)
