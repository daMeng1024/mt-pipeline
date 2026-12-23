"""使用 dws 当前用户身份，在提 master 的原群发送 Markdown 上线进度。"""
from __future__ import annotations

import re
import uuid
from datetime import datetime, timedelta

from mt_pipeline.product_qa import _run_dws, get_self_dingtalk_info
from mt_pipeline.xxl_job import ENVS, ROUTES, FollowupError
from mt_pipeline.zentao import parse_zentao_ref


def original_message(config, source, zid, kind):
    """旧执行记录缺少消息 ID 时，按原群、原时间、发送人及禅道单号唯一匹配。"""
    from mt_pipeline.master_release import parse_master_release_message

    mc = config.master_release
    match = re.fullmatch(r"「(.+?)」(.+?) 通知（(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d)）", source)
    if not match or match[1] != mc.notify_group_name:
        return {}
    gid = mc.notify_group_id.strip()
    if not gid:
        out = _run_dws(config, ["chat", "+chat-search", "--keyword", mc.notify_group_name])
        ids = {g["openConversationId"] for g in out["result"]["groups"]
               if g.get("title") == mc.notify_group_name and g.get("openConversationId")}
        if len(ids) != 1:
            raise FollowupError("未唯一定位原通知群，已停止回群")
        gid = ids.pop()
    start = datetime.fromisoformat(match[3]) - timedelta(seconds=2)
    out = _run_dws(config, ["chat", "message", "list", "--group", gid, "--time", str(start),
                            "--direction", "newer", "--limit", "40"])
    oid = get_self_dingtalk_info(config).get("open_id")
    found = []
    for m in out["result"]["messages"]:
        if m.get("createTime") != match[3]:
            continue
        sig, _ = parse_master_release_message(m, self_open_id=oid, self_names=mc.mention_names)
        if (sig and sig.zentao_id == zid and sig.item_type in ("", kind) and sig.sender_name == match[2]
                and sig.message_id and sig.sender_open_id):
            found.append(dict(group=gid, message=sig.message_id, sender=sig.sender_open_id, account=oid))
    if len(found) != 1:
        raise FollowupError("未唯一定位提 master 原消息，已停止回群")
    return found[0]


def _needs_manual_sql(state):
    manual = {"EXECUTION_FAILED", "REJECTED", "CANCELED", "CANCELLED", "EXPIRED",
              "WAIT_FOR_CONFIRM", "TERMINATED"}
    return bool(state["pending"] and (not state["tickets"] or any(
        t.get("status") in manual for t in state["tickets"])))


def _sql_fields(state):
    """控制台和群消息共用核验结果，待执行和已生效分开展示。"""
    if not state["sql_count"]:
        return [("变更", "无生产 SQL 变更")]
    label = "、".join(state["sql_types"]) or "生产 SQL"
    tickets = state["tickets"]
    auto = state["strategy"] == "AUTO" and not state.get("high_risk")
    success = bool(tickets) and all(t.get("status") == "EXECUTION_SUCCEEDED" for t in tickets)
    if not state["pending"]:
        envs = "、".join(k.upper() for k in (state.get("hashes") or {})) or "生产库"
        if success and auto:
            return [("变更", f"{label} 已自动执行，{envs} 已全部生效（评估不影响业务）")]
        return [("变更", f"{label} 已在 {envs} 全部生效")]
    if not tickets:
        return [("变更", f"{label} 尚未核实生效"), ("处理", "需要人工确认")]
    if _needs_manual_sql(state):
        return [("变更", f"{label} 未全部生效"), ("处理", "需要人工处理")]
    if success:
        return [("变更", f"{label} 工单执行成功"), ("处理", "生产效果待复核")]
    submitted = ("变更", f"{label} 已提交工单")
    if auto:
        return [submitted, ("影响", "评估不影响业务"), ("处理", "审核通过后自动执行")]
    if state["strategy"] == "TIMER" and state.get("scheduled"):
        return [submitted, ("影响", "可能影响业务"), ("处理", f"审核通过后定于 {state['scheduled']} 执行")]
    return [submitted, ("影响", "可能影响业务"), ("处理", "需人工确认执行安排")]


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
    mrs = state["mrs"]
    heading = "📋 **上线进度**"
    if mrs:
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
            heading = "⚠️ **上线变更需要人工处理**"
        fields.extend(_sql_fields(state))
    job = state.get("spec")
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


def send_reply(config, state):
    ref = state["origin"]
    me = get_self_dingtalk_info(config)
    if (not me.get("open_id") or me["open_id"] != ref.get("account")
            or not all(ref.get(k) for k in ("group", "message", "sender"))):
        raise FollowupError("当前登录身份或原消息不匹配，已停止回群")
    # dws 的 reply 固定使用纯文本，会吞掉换行。群 Markdown 保留链接和分项，沿用原消息防重键。
    dedup = str(uuid.uuid5(uuid.NAMESPACE_URL, f"mt-release/{ref['group']}/{ref['message']}"))
    text = reply_text(state, base_url=config.paths.zentao_base_url)
    title = f"{'Bug' if state.get('kind') == 'bug' else 'Task'} #{state['zid']} 上线进度"
    args = ["chat", "message", "send", "--group", ref["group"], "--title", title, "--uuid", dedup]
    if ref["sender"] != me["open_id"]:
        args.extend(["--at-open-dingtalk-ids", ref["sender"]])
        text += f"\n\n<@{ref['sender']}>"
    out = _run_dws(config, [*args, "--text", text])
    if out.get("success") is False or out.get("result") is False or not out or out.get("dry_run"):
        raise FollowupError("原群通知未确认成功，请先检查群记录")
