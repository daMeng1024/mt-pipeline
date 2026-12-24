"""由傻妞1号向个人工作消息处理群发送上线、工单和定时任务通知。"""
from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime, timedelta
from pathlib import Path

from mt_pipeline.notifier import ShaniuNotifier
from mt_pipeline.product_qa import _run_dws, get_self_dingtalk_info
from mt_pipeline.odc_client import FAILED_STATUSES, SUCCEEDED_STATUSES, status_label
from mt_pipeline.xxl_job import ENVS, ROUTES, WORK_GROUP, FollowupError, work_chat
from mt_pipeline.zentao import parse_zentao_ref


def _needs_manual_sql(state):
    manual = FAILED_STATUSES.keys() | {"WAIT_FOR_CONFIRM"}
    if state.get("odc_stage") == "waiting":
        return False
    return bool(state["pending"] and (not state["tickets"] or any(
        t.get("status") in manual for t in state["tickets"])))


def _sql_fields(state):
    """控制台和群消息共用核验结果，待执行和已生效分开展示。"""
    if not state["sql_count"]:
        return [("变更", "无生产 SQL 变更")]
    label = "、".join(state["sql_types"]) or "生产 SQL"
    tickets = state["tickets"]
    auto = state["strategy"] == "AUTO" and not state.get("high_risk")
    execution = {"AUTO": "审核通过后立即执行", "MANUAL": "审核通过后，到 ODC 手动执行"}.get(state["strategy"], "")
    if state["strategy"] == "TIMER":  # 合并前的时刻只是预估，提单时才按当时时间确定
        fixed = state.get("scheduled") and (state.get("merged") or state.get("odc_stage") != "waiting")
        execution = f"审核通过后定于 {state['scheduled']} 执行" if fixed else "按合并后的排期执行"
    success = bool(tickets) and all(t.get("status") in SUCCEEDED_STATUSES for t in tickets)
    if not state["pending"]:
        envs = "、".join(k.upper() for k in (state.get("hashes") or {})) or "生产库"
        if success and auto:
            return [("变更", f"{label} 已自动执行，{envs} 已全部生效（评估不影响业务）")]
        return [("变更", f"{label} 已在 {envs} 全部生效")]
    if state.get("odc_stage") == "waiting":
        change = f"{label} 待提交 ODC 工单"
        if state.get("approved_batch"):
            change += f"（{state['approved_batch']['rows']} 条）"
        return [("变更", change), ("处理", ("通知后提单，" if state.get("merged") else "合并后提单，") + execution)]
    if state.get("odc_stage") == "submitting":
        return [("变更", f"{label} 工单提交结果待核实"), ("处理", "请核对 ODC，未自动重复提单")]
    if not tickets:
        return [("变更", f"{label} 尚未核实生效"), ("处理", "需要人工确认")]
    if _needs_manual_sql(state):
        return [("变更", f"{label} 未全部生效"), ("处理", "需要人工处理")]
    if success:
        return [("变更", f"{label} 工单执行成功"), ("处理", "生产效果待复核")]
    submitted = ("变更", f"{label} 已提交工单")
    return [submitted, ("影响", "可能影响业务" if state.get("high_risk") else "评估不影响业务"),
            ("处理", execution or "需人工确认执行安排")]


def sql_summary(state):
    return "，".join(value for _, value in _sql_fields(state))


def _short_title(state):
    title = " ".join((state.get("title") or "").split())
    # 长标题用本次定时任务的业务简称，保留禅道模块。
    if len(title) > 24 and state.get("configured") and state["spec"].get("name"):
        module = re.match(r"【[^】]{1,10}】", title)
        name = re.sub(r"^\[[^\]]+\]\s*", "", state["spec"]["name"])
        title = (module[0] if module else "") + name
    title = " ".join(title.split()).translate(str.maketrans("[]<>*`", "［］＜＞＊｀"))
    title = re.sub(r"(?<=[一-龥])(?=[A-Za-z])|(?<=[A-Za-z])(?=[一-龥])", " ", title)
    return title if len(title) <= 28 else title[:27].rstrip() + "…"


def reply_text(state, *, base_url=""):
    kind, zid, url = parse_zentao_ref(str(state["zid"]), state.get("kind"), base_url=base_url)
    mrs = state["mrs"] + state.get("extra_mrs", [])
    heading = "✅ 代码已合并至 **master**" if state.get("merged") else "⏳ 代码待合并至 **master**"
    links = [f"[禅道详情]({url})"]
    for mr in mrs:
        if mr.get("web_url"):
            label = "查看 MR" if len(mrs) == 1 else f"{mr['project_path'].split('/')[-1]} !{mr['mr_iid']}"
            links.append(f"[{label}]({mr['web_url']})")
    links.extend(f"[ODC #{t['id']}]({t['url']})" for t in state["tickets"])
    item = "缺陷" if kind == "bug" else "任务"
    fields = [(item, f"[#{zid}]({url}) {_short_title(state)}".rstrip()), ("链接", " | ".join(links))]
    if state["sql_count"]:
        if _needs_manual_sql(state):
            heading = "⚠️ **上线变更需要人工处理**" + ("（代码已合并至 master）" if state.get("merged") else "")
        fields.extend(_sql_fields(state))
    job = state.get("spec")
    if job and not state.get("configured"):
        fields.append(("调度", "待确认定时任务配置，尚未开启"))
    if job and state.get("configured"):
        running = [e for e in ENVS if state["jobs"][e]["running"]]
        if len(running) == len(ENVS):
            status = "EP、MX 已开启"
        elif not running:
            status = "EP、MX 已配置，当前暂停"
        else:
            status = "，".join(f"{e.upper()} {'已开启' if e in running else '已暂停'}" for e in ENVS)
        fields.extend([("调度", status), ("名称", job["handler"])])
        if state.get("auto_at") and len(running) < len(ENVS):
            fields.append(("开启", f"{state['auto_at'][:16]}（核验通过后）"))
        elif not running:
            fields.append(("开启", "待手动确认"))
        fields.append(("执行", f"每天 {job['time']}（北京时间） | {ROUTES[job['route']]}"))
    # 钉钉会合并段内软换行，每个字段单独成段。
    return "\n\n".join([heading, *(f"**{key}：** {value}" for key, value in fields)])


def started_text(state, *, base_url=""):
    kind, zid, url = parse_zentao_ref(str(state["zid"]), state.get("kind"), base_url=base_url)
    spec = state["spec"]
    item = "缺陷" if kind == "bug" else "任务"
    return "\n\n".join([
        "✅ **EP、MX 定时任务已开启**",
        f"**{item}：** [#{zid}]({url}) {_short_title(state)}".rstrip(),
        f"**名称：** {spec['handler']}",
        f"**开启：** {state['started_at']}（北京时间）",
        f"**执行：** 每天 {spec['time']}（北京时间） | {ROUTES[spec['route']]}",
    ])


def ticket_text(state, ticket, previous, *, base_url=""):
    kind, zid, url = parse_zentao_ref(str(state["zid"]), state.get("kind"), base_url=base_url)
    status = ticket["status"]
    icon = "✅" if status in SUCCEEDED_STATUSES else "⚠️" if status in FAILED_STATUSES else "📋"
    envs = next(("、".join(e.upper() for e in t["env_keys"]) for t in state.get("odc_tickets", [])
                 if ticket["id"] in t["flow_instance_ids"]), "")
    todo = ["**处理：** 请到 ODC 手动执行"] if state.get("strategy") == "MANUAL" and status == "WAIT_FOR_EXECUTION" else []
    return "\n\n".join([
        f"{icon} **ODC 工单{status_label(status)}**",
        f"**{'缺陷' if kind == 'bug' else '任务'}：** [#{zid}]({url}) {_short_title(state)}".rstrip(),
        f"**工单：** [#{ticket['id']}]({ticket['url']}) {envs}".rstrip(),
        f"**状态：** {status_label(previous)} → {status_label(status)}", *todo,
    ])


class WorkChatUnavailable(FollowupError):
    """确认消息未送达，可在下一轮重新核验。"""


def _work_group(config, state):
    """核对本地选群和钉钉实时群名，禁止回退到提单群或控制群。"""
    group = work_chat(config.paths.agent_workspace_root).get("openConversationId")
    if not isinstance(group, str) or not group.strip():
        raise FollowupError(f"未配置{WORK_GROUP}群的 openConversationId")
    expected = (state.get("origin") or {}).get("account")
    if expected and get_self_dingtalk_info(config).get("open_id") != expected:
        raise FollowupError("当前登录身份与上线记录不一致")
    out = _run_dws(config, ["chat", "+chat-search", "--keyword", WORK_GROUP])
    groups = out["result"]["groups"]
    if not any(g.get("title") == WORK_GROUP and g.get("openConversationId") == group for g in groups):
        raise FollowupError(f"未核实{WORK_GROUP}群，已停止发送")
    return group


def _work_robot(config):
    # 与每日夸夸、记忆整理共用傻妞1号。paths.shaniu_config 属于个人测试群。
    root = Path(config.paths.agent_root_dir or "/mnt/d/agent").expanduser()
    try:
        data = json.loads((root / "config/dingtalk/daily-review-webhook.json").read_text(encoding="utf-8-sig"))
        token, secret = data["accessToken"].strip(), data["secret"].strip()
        if token and secret and not token.lower().startswith("http"):
            return token, secret
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        pass
    raise WorkChatUnavailable("傻妞1号配置不完整，本轮未发送")


def send_work_message(config, state, title, text):
    tracked = state["mrs"] + state.get("extra_mrs", [])
    if not state.get("merged") or not state["mrs"] or not all(m.get("already_merged") for m in tracked):
        raise FollowupError("Master MR 尚未全部合并")
    _send(config, state, title, text)


def send_block_notice(config, state, reason):
    """上线被拦，等人处理。这是唯一不要求 Master MR 已全部合并的消息。"""
    kind, zid, url = parse_zentao_ref(str(state["zid"]), state.get("kind"), base_url=config.paths.zentao_base_url)
    links = [f"[{m['project_path'].split('/')[-1]} !{m['mr_iid']}]({m['web_url']})"
             for m in state["mrs"] + state.get("extra_mrs", []) if m.get("web_url")]
    _send(config, state, f"{'Bug' if kind == 'bug' else 'Task'} #{zid} 上线被拦", "\n\n".join([
        "⚠️ **上线被拦，需要处理**",
        f"**{'缺陷' if kind == 'bug' else '任务'}：** [#{zid}]({url}) {_short_title(state)}".rstrip(),
        f"**原因：** {' '.join(reason.split())}",
        *([f"**链接：** {' | '.join(links)}"] if links else []),
    ]))


def _send(config, state, title, text):
    try:
        _work_group(config, state)
    except FollowupError as exc:
        raise WorkChatUnavailable(str(exc)) from None
    except Exception:
        raise WorkChatUnavailable(f"无法核实{WORK_GROUP}群，本轮未发送") from None
    token, secret = _work_robot(config)
    sent, reason = ShaniuNotifier.send_robot_markdown(token, secret, title, text)
    if sent is False:
        raise WorkChatUnavailable(f"傻妞1号未发送，{reason}")
    if sent is not True:
        raise FollowupError(f"傻妞1号发送结果待核实，{reason}")


def _reply_content(config, state, started):
    label, render = ("定时任务已开启", started_text) if started else ("Master 已合并", reply_text)
    title = f"{'Bug' if state.get('kind') == 'bug' else 'Task'} #{state['zid']} {label}"
    return title, render(state, base_url=config.paths.zentao_base_url)


def _digest(text):
    return hashlib.sha256(text.strip().encode()).hexdigest()


def reply_digest(config, state, started):
    return _digest(_reply_content(config, state, started)[1])


def read_reply_receipt(config, state, *, started, since, digest):
    """返回匹配消息时间。空字符串表示完整记录中没有该消息，None 表示无法确定。"""
    title, _ = _reply_content(config, state, started)
    group = _work_group(config, state)
    start = datetime.fromisoformat(since) - timedelta(seconds=5)
    out = _run_dws(config, ["chat", "message", "list", "--group", group,
                            "--time", start.strftime("%Y-%m-%d %H:%M:%S"),
                            "--direction", "newer", "--limit", "100"])
    result = out.get("result") or {}
    rows = result.get("messages")
    if out.get("success") is not True or not isinstance(rows, list):
        return None
    complete = result.get("hasMore") is False and result.get("retryable") is False
    for msg in rows:
        if (not isinstance(msg, dict) or msg.get("openConversationId") != group
                or not msg.get("sender") or not msg.get("openMessageId") or not msg.get("messageType")
                or (msg["messageType"] == "markdown" and not msg.get("markdownTitle"))):
            complete = False
            continue
        try:
            within_window = datetime.fromisoformat(msg.get("createTime")) >= start
        except (TypeError, ValueError):
            complete = False
            continue
        if not within_window:
            complete = False
            continue
        content = msg.get("content")
        same_body = isinstance(content, str) and _digest(content) == digest
        if (msg["sender"] == "傻妞1号" and msg.get("messageType") == "markdown"
                and msg.get("markdownTitle") == title and same_body):
            return msg["createTime"]
        # 同标题、同正文或不完整的消息都可能是目标消息，不能当作缺失。
        if msg.get("markdownTitle") == title or same_body or not isinstance(content, str):
            complete = False
    return "" if complete else None


def send_reply(config, state, *, started=False):
    if started and not jobs_started(state):
        raise FollowupError("未确认 EP、MX 定时任务均已开启")
    title, text = _reply_content(config, state, started)
    send_work_message(config, state, title, text)


def jobs_started(state):
    return bool(state.get("started_at") and state.get("configured") and all(
        state["jobs"].get(e, {}).get("running") for e in ENVS))
