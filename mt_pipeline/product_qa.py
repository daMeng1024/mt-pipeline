"""产品业务问题自动分流、钉钉项目表查人（产品+测试）、建专项群/私聊发送与 5 分钟轮询回读模块。"""

from __future__ import annotations

import json
import re
import subprocess
import threading
import time
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from mt_pipeline.config import AppConfig
from mt_pipeline.db import Database


class ProductQAError(RuntimeError):
    pass


# ==================== 1. 方案待确认问题自动分流 ====================

TECH_KEYWORDS = (
    ".java",
    "controller",
    "service",
    "mapper",
    "ddl",
    "alter table",
    "sql",
    "redis",
    "cache",
    "索引",
    "字段关联",
    "表字段",
    "枚举",
    "线程池",
    "并发",
    "事务",
    "接口签名",
    "数据库写操作",
    "sys_role",
    "sys_config",
    "prod_s_sku",
    "amazon_fba",
    "nacos",
    "xxl-job",
    "mq",
)


def _extract_numbered_items(section_text: str) -> List[str]:
    """把章节内的编号/列表项（含缩进子项）合并为独立条目列表。"""
    items: List[str] = []
    cur: List[str] = []
    for raw in (section_text or "").splitlines():
        line = raw.rstrip()
        if not line.strip():
            continue
        if re.match(r"^\s*(?:\d+[.、)）]|[-*+])\s+", line) and not re.match(
            r"^\s{2,}(?:[-*+]|o)\s+", line
        ):
            if cur:
                items.append("\n".join(cur).strip())
            cleaned = re.sub(r"^\s*(?:\d+[.、)）]|[-*+])\s+", "", line).strip()
            cur = [cleaned]
        else:
            if cur:
                cur.append("  " + line.strip())
            else:
                cur = [line.strip()]
    if cur:
        items.append("\n".join(cur).strip())
    # 过滤掉纯“无”占位
    return [
        x
        for x in items
        if x and x.strip("。.;； ") not in ("无", "暂无", "无待确认项", "暂无待确认项")
    ]


def _split_heading_sections(md: str) -> List[Tuple[int, str, str]]:
    """返回 [(level, title, body), ...]。"""
    sections: List[Tuple[int, str, str]] = []
    lines = (md or "").replace("\r\n", "\n").splitlines()
    cur_lvl = 0
    cur_title = ""
    cur_buf: List[str] = []
    for ln in lines:
        m = re.match(r"^(#{1,6})\s+(.*)$", ln)
        if m:
            if cur_title:
                sections.append((cur_lvl, cur_title, "\n".join(cur_buf)))
            cur_lvl = len(m.group(1))
            cur_title = m.group(2).strip()
            cur_buf = []
        else:
            cur_buf.append(ln)
    if cur_title:
        sections.append((cur_lvl, cur_title, "\n".join(cur_buf)))
    return sections


def _looks_like_pure_tech(item_text: str) -> bool:
    """启发式兜底（仅用于尚未按 5.1/5.2 分节的历史 plan.md）。"""
    low = item_text.lower()
    # 业务词明显优先归产品（如“要不要”“算不算”“是否只看”“能否”“按钮”“流程”“权限”）
    biz_signals = ("要不要", "算不算", "是否只看", "是否需要", "能否", "按钮", "流程", "原型", "超期", "权限", "交期", "页面", "文案", "外语")
    has_biz = any(b in item_text for b in biz_signals)
    has_tech = any(k in low for k in TECH_KEYWORDS)
    if has_tech and not has_biz:
        return True
    return False


def _clean_for_product(text: str) -> str:
    """清理少量纯开发代码行号后缀，同时保留换行与缩进子项以便 Markdown 正常渲染。"""
    out_lines: List[str] = []
    for raw in (text or "").splitlines():
        m = re.match(r"^(\s*)(.*)$", raw)
        indent, body = (m.group(1), m.group(2)) if m else ("", raw)
        body = re.sub(r"`?[A-Za-z0-9_]+\.java:\d+`?", "", body)
        body = re.sub(r"[ \t]{2,}", " ", body).strip()
        if body:
            out_lines.append(f"{indent}{body}")
    return "\n".join(out_lines).strip()


def extract_questions_from_plan(plan_md: str) -> Tuple[List[str], List[str]]:
    """从 plan.md 提取 (tech_questions, biz_questions)。
    - 优先精准匹配 Prompt 约定的子章节（技术/研发待确认 vs 业务/需求待确认）；
    - 对历史旧格式 plan.md（只有单一「待确认取舍点」章节），按启发式规则初分，用户可在页面微调。
    """
    sections = _split_heading_sections(plan_md)
    tech_items: List[str] = []
    biz_items: List[str] = []
    found_explicit_split = False

    for _, title, body in sections:
        if any(k in title for k in ("技术/研发待确认", "技术待确认", "开发待确认", "研发待确认")):
            tech_items.extend(_extract_numbered_items(body))
            found_explicit_split = True
        elif any(k in title for k in ("业务/需求待确认", "业务待确认", "待问产品", "需问产品", "产品待确认")):
            biz_items.extend(_extract_numbered_items(body))
            found_explicit_split = True

    if found_explicit_split:
        return tech_items, biz_items

    # 兼容历史未分节的「待确认取舍点 / 待确认项」章节
    for _, title, body in sections:
        if any(k in title for k in ("待确认", "取舍点", "待拍板")):
            raw_items = _extract_numbered_items(body)
            for it in raw_items:
                if _looks_like_pure_tech(it):
                    tech_items.append(it)
                else:
                    biz_items.append(_clean_for_product(it))
            break

    return tech_items, biz_items


GROUP_TAIL_HINT = "麻烦帮忙按序号确认一下，有补充也可以直接发群里，收到后我们就按确认口径开工~"
DM_TAIL_HINT = "麻烦方便时直接「引用回复」这条消息按序号确认一下哈~"


def adapt_draft_content_for_channel(content: str, channel: str) -> str:
    """发送前按实际渠道（dm/group）自动修正系统默认尾注，避免私聊里出现“直接发群里”。"""
    text = content or ""
    if channel == "dm" and GROUP_TAIL_HINT in text:
        return text.replace(GROUP_TAIL_HINT, DM_TAIL_HINT)
    if channel == "group" and DM_TAIL_HINT in text:
        return text.replace(DM_TAIL_HINT, GROUP_TAIL_HINT)
    return text


def build_product_draft(
    *,
    zentao_id: str,
    title: str,
    zentao_url: str,
    biz_questions: List[str],
    channel: str = "group",
) -> Tuple[str, str, str]:
    """构造 (draft_title, draft_content, group_name)。"""
    clean_title = (title or f"禅道 #{zentao_id}").strip()
    short_title = re.sub(r"\s+", " ", clean_title)[:28]
    group_name = f"#{zentao_id} {short_title}"
    draft_title = f"【业务口径确认】#{zentao_id} {short_title}"

    if biz_questions:
        formatted_items: List[str] = []
        for i, q in enumerate(biz_questions, 1):
            sub_lines = q.splitlines()
            first = sub_lines[0].strip() if sub_lines else ""
            rest = [f"   {ln.strip()}" for ln in sub_lines[1:] if ln.strip()]
            formatted_items.append("\n".join([f"{i}. {first}", *rest]))
        numbered = "\n".join(formatted_items)
    else:
        numbered = "1. （请补充需要产品确认的业务问题）"

    tail_hint = GROUP_TAIL_HINT if channel == "group" else DM_TAIL_HINT
    ref_link = f"[#{zentao_id}《{clean_title}》]({zentao_url})" if zentao_url else f"#{zentao_id}《{clean_title}》"
    content = (
        f"关于禅道 {ref_link}，开发前有几个业务口径麻烦确认下：\n\n"
        f"{numbered}\n\n"
        f"{tail_hint}"
    )
    return draft_title, content, group_name


def build_mr_product_draft(
    *,
    zentao_id: str,
    title: str,
    zentao_url: str,
    questions: List[str],
    channel: str = "group",
) -> Tuple[str, str, str]:
    """构造 MR 评审阶段向产品追问的 (draft_title, draft_content, group_name)。"""
    clean_title = (title or f"禅道 #{zentao_id}").strip()
    short_title = re.sub(r"\s+", " ", clean_title)[:28]
    group_name = f"#{zentao_id} {short_title}"
    draft_title = f"【MR评审确认】#{zentao_id} {short_title}"

    if questions:
        formatted_items: List[str] = []
        for i, q in enumerate(questions, 1):
            sub_lines = q.splitlines()
            first = sub_lines[0].strip() if sub_lines else ""
            rest = [f"   {ln.strip()}" for ln in sub_lines[1:] if ln.strip()]
            formatted_items.append("\n".join([f"{i}. {first}", *rest]))
        numbered = "\n".join(formatted_items)
    else:
        numbered = "1. （请补充需要产品确认的 MR 评审口径问题）"

    tail_hint = GROUP_TAIL_HINT if channel == "group" else DM_TAIL_HINT
    ref_link = f"[#{zentao_id}《{clean_title}》]({zentao_url})" if zentao_url else f"#{zentao_id}《{clean_title}》"
    content = (
        f"关于禅道 {ref_link}，代码评审（MR Review）时遇到以下业务口径细节，麻烦确认下，确认后我们一并修改：\n\n"
        f"{numbered}\n\n"
        f"{tail_hint}"
    )
    return draft_title, content, group_name


def format_replies_for_mr_answers(
    *, inquiry: Dict[str, Any], replies: List[Dict[str, Any]], extra_note: str = ""
) -> str:
    """把 MR 评审阶段的产品确认回复格式化为可追加到 mr_watch.product_answers 的文本。"""
    source_label = (
        f"任务专项群「{inquiry.get('group_name') or inquiry.get('group_id')}」"
        if inquiry.get("channel") == "group"
        else f"产品同事 {inquiry.get('product_name') or ''} 的钉钉私聊"
    )
    lines = [f"【来自{source_label}的确认回复】"]
    for r in replies:
        q_part = f"（引用：{r['quoted']}）" if r.get("quoted") else ""
        lines.append(f"- [{r.get('time', '')}] {r.get('sender', '产品')}{q_part}：{r.get('content', '')}")
    if extra_note.strip():
        lines.append(f"- 开发补充说明：{extra_note.strip()}")
    return "\n".join(lines)


# ==================== 2. dws-wrapper 确定性调用封装 ====================

def _run_dws(config: AppConfig, args: List[str], timeout: int = 30) -> Dict[str, Any]:
    dws_bin = Path(config.paths.dws_wrapper_bin)
    cmd_bin = str(dws_bin) if dws_bin.exists() else "dws-wrapper"
    try:
        proc = subprocess.run(
            [cmd_bin, *args],
            capture_output=True,
            text=True,
            timeout=timeout,
        )
    except FileNotFoundError as exc:
        raise ProductQAError(f"未找到 dws-wrapper: {cmd_bin}") from exc
    except subprocess.TimeoutExpired as exc:
        raise ProductQAError(f"调用 dws-wrapper 超时: {' '.join(args[:4])}") from exc

    raw = (proc.stdout or "").strip()
    if not raw:
        raise ProductQAError(
            f"dws-wrapper 返回为空 (exit={proc.returncode}): {(proc.stderr or '')[:300]}"
        )
    try:
        outer = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ProductQAError(f"dws-wrapper 返回非 JSON: {raw[:300]}") from exc

    if outer.get("status") != "ok" or outer.get("exitCode") not in (0, None):
        err_detail = outer.get("stderr") or outer.get("error") or raw[:300]
        raise ProductQAError(f"dws-wrapper 调用失败: {err_detail}")

    out = outer.get("stdout")
    if isinstance(out, str):
        try:
            out = json.loads(out)
        except json.JSONDecodeError:
            pass
    return out if isinstance(out, dict) else {"raw": out}


def get_self_dingtalk_info(config: AppConfig) -> Dict[str, str]:
    """获取当前登录用户自己的钉钉 userId / openDingTalkId / 姓名。"""
    data = _run_dws(config, ["contact", "user", "get-self"])
    res = data.get("result") or []
    if isinstance(res, list) and res:
        emp = res[0].get("orgEmployeeModel") or {}
        return {
            "user_id": str(emp.get("userId") or emp.get("orgUserId") or ""),
            "open_id": str(emp.get("openDingTalkId") or ""),
            "name": str(emp.get("orgUserName") or ""),
        }
    return {"user_id": "", "open_id": "", "name": ""}


def get_dingtalk_user_by_id(config: AppConfig, user_id: str) -> Dict[str, str]:
    if not user_id:
        return {}
    data = _run_dws(config, ["contact", "user", "get", "--user-id", str(user_id)])
    res = data.get("result") or []
    if isinstance(res, list) and res:
        emp = res[0].get("orgEmployeeModel") or {}
        uid = str(emp.get("orgUserId") or emp.get("userId") or user_id)
        open_id = str(emp.get("openDingTalkId") or "")
        name = str(emp.get("orgUserName") or "")
        title = str(emp.get("orgTitle") or "")
        # contact user get 部分租户不返回 openDingTalkId，按姓名二次匹配补齐（供群聊 @产品 使用）
        if not open_id and name:
            try:
                for h in search_dingtalk_users(config, name):
                    if h.get("user_id") == uid and h.get("open_id"):
                        open_id = h["open_id"]
                        break
            except Exception:
                pass
        return {
            "user_id": uid,
            "open_id": open_id,
            "name": name,
            "title": title,
        }
    return {"user_id": str(user_id), "open_id": "", "name": "", "title": ""}


def search_dingtalk_users(config: AppConfig, keyword: str) -> List[Dict[str, str]]:
    kw = (keyword or "").strip()
    if not kw:
        return []
    data = _run_dws(config, ["contact", "user", "search", "--query", kw])
    users: List[Dict[str, str]] = []
    # 兼容不同字段路径
    candidates = (
        data.get("result")
        or data.get("users")
        or data.get("items")
        or (data.get("data", {}).get("list") if isinstance(data.get("data"), dict) else [])
        or []
    )
    if isinstance(candidates, dict):
        candidates = candidates.get("list") or candidates.get("items") or []
    for item in candidates:
        if not isinstance(item, dict):
            continue
        emp = item.get("orgEmployeeModel") if isinstance(item.get("orgEmployeeModel"), dict) else item
        uid = str(emp.get("userId") or emp.get("orgUserId") or emp.get("userid") or "")
        name = str(emp.get("name") or emp.get("orgUserName") or emp.get("nick") or "")
        oid = str(emp.get("openDingTalkId") or "")
        title = str(emp.get("title") or emp.get("orgTitle") or "")
        dept = ""
        depts = emp.get("depts")
        if isinstance(depts, list) and depts and isinstance(depts[0], dict):
            dept = str(depts[0].get("deptName") or "")
        if uid or name:
            users.append(
                {
                    "user_id": uid,
                    "open_id": oid,
                    "name": name,
                    "title": title,
                    "dept": dept,
                }
            )
    return users[:15]


def _lookup_zentao_realname(config: AppConfig, account: str) -> str:
    """通过 zentao_user_list 把禅道登录账号（如 qicc）映射为真实姓名。"""
    acct = (account or "").strip()
    if not acct:
        return ""
    if any("\u4e00" <= ch <= "\u9fff" for ch in acct):
        return acct
    script = Path(config.paths.zentao_api_script)
    if not script.exists():
        return acct
    from mt_pipeline.zentao import clean_zentao_env

    py_bin = config.paths.zentao_python
    if not Path(py_bin).exists():
        py_bin = "python3"
    try:
        proc = subprocess.run(
            [py_bin, str(script), "zentao_user_list", "{}"],
            capture_output=True,
            text=True,
            env=clean_zentao_env(),
            timeout=25,
        )
        if proc.returncode != 0:
            return acct
        data = json.loads(proc.stdout)
        users = data.get("users") or data.get("result") or []
        for u in users:
            if isinstance(u, dict) and u.get("account") == acct:
                return str(u.get("realname") or acct)
    except Exception:
        pass
    return acct


def find_project_records(config: AppConfig, zentao_id: str) -> List[Dict[str, Any]]:
    """项目进度表全文查询。调用方根据使用场景校验任务号。"""
    qa = config.product_qa
    tbl = _run_dws(
        config,
        ["aitable", "+find-record", "--base", qa.dingtalk_base_id,
         "--table", qa.dingtalk_table_id, "--query", zentao_id],
        timeout=25,
    )
    return (tbl.get("data") or {}).get("records") or []


def resolve_product_and_tester(
    config: AppConfig, *, task: Dict[str, Any]
) -> Dict[str, str]:
    """按用户确认顺序定位产品同事与测试同事：
    1. 优先查钉钉「项目进度管理表 / 任务管理」的「产品」和「测试」列（直接拿钉钉 userId）；
    2. 表格无记录或产品列为空时，退回禅道 openedBy 创建人 → 查钉钉通讯录。
    """
    zentao_id = str(task.get("zentao_id") or "").strip()
    qa_cfg = config.product_qa
    res = {
        "product_source": "",
        "product_name": "",
        "product_user_id": "",
        "product_open_id": "",
        "product_title": "",
        "tester_name": "",
        "tester_user_id": "",
    }

    # 1. 优先查钉钉项目进度管理表
    try:
        records = find_project_records(config, zentao_id)
        matched_rec = None
        for rec in records:
            cells = rec.get("cells") or {}
            desc = str(cells.get(qa_cfg.field_task_desc) or "")
            if re.search(rf"(?<!\d){re.escape(zentao_id)}(?!\d)", desc):
                matched_rec = rec
                break
        if matched_rec is None and len(records) == 1:
            matched_rec = records[0]

        if matched_rec:
            cells = matched_rec.get("cells") or {}
            prod_cell = cells.get(qa_cfg.field_product_user)
            if isinstance(prod_cell, list) and prod_cell and isinstance(prod_cell[0], dict):
                p_uid = str(prod_cell[0].get("userId") or "")
                if p_uid:
                    uinfo = get_dingtalk_user_by_id(config, p_uid)
                    res["product_source"] = "dingtalk_table"
                    res["product_user_id"] = uinfo.get("user_id") or p_uid
                    res["product_open_id"] = uinfo.get("open_id") or ""
                    res["product_name"] = uinfo.get("name") or ""
                    res["product_title"] = uinfo.get("title") or "产品"

            # 顺便拿「测试」列，建任务专项群时自动带上测试同事
            tester_cell = cells.get(qa_cfg.field_tester_user)
            tester_text = cells.get(qa_cfg.field_tester_text)
            if isinstance(tester_text, dict):
                vals = tester_text.get("value") or []
                res["tester_name"] = str(vals[0]).strip() if vals else ""
            if isinstance(tester_cell, list) and tester_cell and isinstance(tester_cell[0], dict):
                t_uid = str(tester_cell[0].get("userId") or "")
                if t_uid:
                    res["tester_user_id"] = t_uid
                    if not res["tester_name"]:
                        tinfo = get_dingtalk_user_by_id(config, t_uid)
                        res["tester_name"] = tinfo.get("name") or ""
    except Exception:
        pass

    # 2. 若项目进度表未找到产品，兜底查禅道创建人 openedBy
    if not res["product_user_id"]:
        zdata = task.get("zentao_data") or {}
        inner = zdata.get("task") or zdata.get("bug") or zdata
        opened_by = inner.get("openedBy") if isinstance(inner, dict) else ""
        if isinstance(opened_by, dict):
            opened_name = str(
                opened_by.get("realname") or opened_by.get("account") or ""
            ).strip()
        else:
            opened_name = _lookup_zentao_realname(config, str(opened_by or ""))

        if opened_name:
            try:
                hits = search_dingtalk_users(config, opened_name)
                exact = next((h for h in hits if h["name"] == opened_name), None)
                chosen = exact or (hits[0] if len(hits) == 1 else None)
                if chosen and chosen.get("user_id"):
                    uinfo = (
                        get_dingtalk_user_by_id(config, chosen["user_id"])
                        if not chosen.get("open_id")
                        else chosen
                    )
                    res["product_source"] = "zentao_creator"
                    res["product_user_id"] = uinfo.get("user_id") or chosen["user_id"]
                    res["product_open_id"] = uinfo.get("open_id") or ""
                    res["product_name"] = uinfo.get("name") or opened_name
                    res["product_title"] = uinfo.get("title") or ""
                else:
                    res["product_source"] = "zentao_creator"
                    res["product_name"] = opened_name
            except Exception:
                res["product_source"] = "zentao_creator"
                res["product_name"] = opened_name

    # 防误发给自己：如果查出来的产品恰好是当前登录人自己，保留姓名提示但清空 user_id 提醒人工手选
    try:
        me = get_self_dingtalk_info(config)
        if me.get("user_id") and res["product_user_id"] == me["user_id"]:
            res["product_source"] = "self_detected"
            res["product_user_id"] = ""
            res["product_open_id"] = ""
    except Exception:
        pass

    return res


def create_task_group(
    config: AppConfig, *, group_name: str, member_user_ids: List[str]
) -> str:
    """调用 dws-wrapper chat group create 建立内部专项群，返回 openConversationId。"""
    dedup_ids: List[str] = []
    for uid in member_user_ids:
        u = str(uid or "").strip()
        if u and u not in dedup_ids:
            dedup_ids.append(u)
    if len(dedup_ids) < 2:
        raise ProductQAError("建群至少需要包含你和产品同事在内的成员 userId")

    out = _run_dws(
        config,
        [
            "chat",
            "group",
            "create",
            "--name",
            group_name,
            "--users",
            ",".join(dedup_ids),
            "--type",
            "INTERNAL",
        ],
        timeout=30,
    )
    # 兼容提取 openConversationId
    def _find_cid(obj: Any) -> str:
        if isinstance(obj, dict):
            for k in ("openConversationId", "open_conversation_id", "conversationId", "chatId"):
                if obj.get(k):
                    return str(obj[k])
            for v in obj.values():
                found = _find_cid(v)
                if found:
                    return found
        elif isinstance(obj, list):
            for x in obj:
                found = _find_cid(x)
                if found:
                    return found
        return ""

    cid = _find_cid(out)
    if not cid:
        raise ProductQAError(f"建群成功但未解析到 openConversationId: {str(out)[:300]}")
    return cid


def send_inquiry_message(
    config: AppConfig,
    *,
    channel: str,
    group_id: str = "",
    product_user_id: str = "",
    product_open_id: str = "",
    title: str,
    content: str,
) -> Dict[str, str]:
    """发送群消息（带 @产品）或私聊消息。正文直传 --text（绝不用 @file）。"""
    idem_uuid = f"mtqa-{uuid.uuid4().hex[:16]}"
    sent_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    if channel == "group":
        if not group_id:
            raise ProductQAError("群聊模式缺少 openConversationId")
        args = ["chat", "message", "send", "--group", group_id, "--title", title, "--uuid", idem_uuid]
        final_text = content
        if product_open_id:
            at_token = f"<@{product_open_id}>"
            if at_token not in final_text:
                final_text = f"{at_token} {final_text}"
            args.extend(["--at-open-dingtalk-ids", product_open_id])
        args.extend(["--text", final_text])
    else:
        if not product_user_id:
            raise ProductQAError("私聊模式缺少产品同事 userId")
        args = [
            "chat",
            "message",
            "send",
            "--user",
            product_user_id,
            "--title",
            title,
            "--uuid",
            idem_uuid,
            "--text",
            content,
        ]

    out = _run_dws(config, args, timeout=30)
    # 尝试提取发送后的 openMessageId，供后续引用匹配
    def _find_mid(obj: Any) -> str:
        if isinstance(obj, dict):
            for k in ("openMessageId", "messageId", "msgId"):
                if obj.get(k):
                    return str(obj[k])
            for v in obj.values():
                found = _find_mid(v)
                if found:
                    return found
        return ""

    return {
        "sent_at": sent_at,
        "sent_msg_id": _find_mid(out),
    }


def fetch_new_replies(
    config: AppConfig,
    *,
    inquiry: Dict[str, Any],
    self_open_id: str,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """只读拉取目标群聊或私聊的新回复。
    返回 (confirmed_replies, unconfirmed_dm_replies)：
    - 群聊模式（channel == 'group'）：群里所有非本人发送的新消息全部视为本单确认回复；
    - 私聊模式（channel == 'dm'）：
      * 引用了本单发送消息（或消息内容明确提到本禅道号）→ confirmed_replies（可直接自动 --resume）；
      * 普通未引用私聊消息 → unconfirmed_dm_replies（防串单：先推傻妞和页面等你点一下确认再吸收）。
    """
    channel = inquiry.get("channel") or "group"
    sent_at = inquiry.get("sent_at") or inquiry.get("created_at") or ""
    if not sent_at:
        return [], []

    seen = set(inquiry.get("seen_msg_ids") or [])
    if channel == "group":
        gid = inquiry.get("group_id") or ""
        if not gid:
            return [], []
        target_args = ["--group", gid]
    else:
        uid = inquiry.get("product_user_id") or ""
        if not uid:
            return [], []
        target_args = ["--user", uid]

    out = _run_dws(
        config,
        [
            "chat",
            "message",
            "list",
            *target_args,
            "--time",
            sent_at,
            "--direction",
            "newer",
            "--limit",
            "30",
        ],
        timeout=25,
    )
    messages = (out.get("result") or {}).get("messages") or []
    confirmed: List[Dict[str, Any]] = []
    unconfirmed: List[Dict[str, Any]] = []

    sent_msg_id = inquiry.get("sent_msg_id") or ""
    # 按时间正序整理
    messages_sorted = sorted(messages, key=lambda m: str(m.get("createTime") or ""))

    for m in messages_sorted:
        if not isinstance(m, dict):
            continue
        mid = str(m.get("openMessageId") or "")
        if not mid or mid in seen or mid == sent_msg_id:
            continue
        sender_oid = str(m.get("senderOpenDingTalkId") or "")
        if self_open_id and sender_oid == self_open_id:
            continue
        content = str(m.get("content") or "").strip()
        if not content:
            continue

        quoted = m.get("quotedMessage")
        quoted_id = str(quoted.get("openMessageId") or "") if isinstance(quoted, dict) else ""
        quoted_text = str(quoted.get("content") or "") if isinstance(quoted, dict) else ""

        entry = {
            "id": mid,
            "time": str(m.get("createTime") or ""),
            "sender": str(m.get("sender") or inquiry.get("product_name") or "同事"),
            "content": content,
            "quoted": quoted_text[:200] if quoted_text else "",
            "is_quoted_match": bool(sent_msg_id and quoted_id == sent_msg_id),
        }

        if channel == "group":
            confirmed.append(entry)
        else:
            # 私聊防串单：命中引用本条消息，或消息正文带了本禅道号才自动吸收；否则进待确认队列
            draft_title = inquiry.get("draft_title") or ""
            m_zid = re.search(r"#(\d{3,})", draft_title)
            zid_str = m_zid.group(1) if m_zid else ""
            if entry["is_quoted_match"] or (zid_str and zid_str in content) or (
                zid_str and zid_str in quoted_text
            ):
                confirmed.append(entry)
            else:
                unconfirmed.append(entry)

    return confirmed, unconfirmed


def format_replies_for_plan_resume(
    *, inquiry: Dict[str, Any], replies: List[Dict[str, Any]], extra_note: str = ""
) -> str:
    """把产品/群内回复拼成清晰上下文，直接喂给原 ANALYZE 会话 --resume 更新方案。"""
    source_label = (
        f"任务专项群「{inquiry.get('group_name') or inquiry.get('group_id')}」"
        if inquiry.get("channel") == "group"
        else f"产品同事 {inquiry.get('product_name') or ''} 的钉钉私聊"
    )
    lines = [
        f"以下是来自{source_label}的最新业务口径确认回复：",
        "",
    ]
    for r in replies:
        q_part = f"（引用：{r['quoted']}）" if r.get("quoted") else ""
        lines.append(f"- [{r.get('time', '')}] {r.get('sender', '产品')}{q_part}：{r.get('content', '')}")
    if extra_note.strip():
        lines.extend(["", f"开发补充说明：{extra_note.strip()}"])
    lines.extend(
        [
            "",
            "请结合以上产品确认结论更新实施方案（docs/plan.md）：",
            "1. 将已明确的业务规则写入方案正文；",
            "2. 把已确认的问题从「5.2 业务/需求待确认」移出（全部确认则写“无”）；",
            "3. 保留仍需开发拍板的「5.1 技术/研发待确认」项。",
        ]
    )
    return "\n".join(lines)


# ==================== 3. 后台 5 分钟零额度轮询守护线程 ====================

class ProductReplyPoller:
    """后台每 N 秒（默认 300s）只读轮询 SENT_WAITING 状态的沟通单，拉到回复自动 --resume 更新方案。"""

    def __init__(self, config: AppConfig, db: Database, runner, notifier) -> None:
        self.config = config
        self.db = db
        self.runner = runner
        self.notifier = notifier
        self._stop_ev = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._self_open_id_cache: Optional[str] = None

    def start(self) -> None:
        if not self.config.product_qa.enabled:
            return
        if self._thread and self._thread.is_alive():
            return
        self._thread = threading.Thread(
            target=self._loop, name="mt-product-qa-poller", daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop_ev.set()

    def _get_self_open_id(self) -> str:
        if self._self_open_id_cache is None:
            try:
                me = get_self_dingtalk_info(self.config)
                self._self_open_id_cache = me.get("open_id") or ""
            except Exception:
                self._self_open_id_cache = ""
        return self._self_open_id_cache

    def poll_one(self, inquiry_id: int) -> Dict[str, Any]:
        """执行单条沟通单的一次只读拉取（支持定时器和手工“立即拉取”共用）。"""
        inq = self.db.get_inquiry(inquiry_id)
        if not inq:
            raise ProductQAError(f"沟通单 #{inquiry_id} 不存在")
        owner = self.db.get_task(inq["task_id"])
        if (owner or {}).get("status") == "MANUAL_TAKEOVER" or inq["status"] not in ("SENT_WAITING", "REPLIED_DONE"):
            return {"new_confirmed": 0, "new_unconfirmed": 0, "inquiry": inq}

        now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        self_oid = self._get_self_open_id()
        confirmed, unconfirmed = fetch_new_replies(
            self.config, inquiry=inq, self_open_id=self_oid
        )

        seen = list(inq.get("seen_msg_ids") or [])
        all_replies = list(inq.get("replies") or [])
        pending_replies = list(inq.get("pending_replies") or [])

        for r in confirmed:
            if r["id"] not in seen:
                seen.append(r["id"])
                all_replies.append(r)
        for r in unconfirmed:
            if r["id"] not in seen:
                seen.append(r["id"])
                pending_replies.append(r)

        updates: Dict[str, Any] = {
            "last_polled_at": now_str,
            "seen_msg_ids": seen,
            "replies": all_replies,
            "pending_replies": pending_replies,
            "error_message": "",
        }
        task_id = inq["task_id"]
        task = self.db.get_task(task_id)
        extra_ctx = dict((task or {}).get("extra_context") or {})
        mr_watch = dict(extra_ctx.get("mr_watch") or {})
        is_mr_qa = (
            mr_watch.get("product_qa_inquiry_id") == inquiry_id
            or (
                bool(task)
                and task.get("status") in ("DELIVERED", "WAIT_MR_APPROVAL")
                and str(inq.get("draft_title") or "").startswith("【MR评审确认】")
            )
        )

        if confirmed:
            updates["status"] = (
                "REPLIED_DONE"
                if is_mr_qa or not self.config.product_qa.auto_resume_on_reply
                else "REPLIED_UPDATING"
            )

        updated = self.db.update_inquiry(inquiry_id, **updates)

        if confirmed:
            preview = "; ".join(f"{r['sender']}: {r['content'][:60]}" for r in confirmed)
            if is_mr_qa:
                answer_block = format_replies_for_mr_answers(
                    inquiry=updated, replies=confirmed
                )
                prev_ans = str(mr_watch.get("product_answers") or "").strip()
                mr_watch["product_answers"] = (
                    (prev_ans + "\n\n" + answer_block) if prev_ans else answer_block
                )
                extra_ctx["mr_watch"] = mr_watch
                self.db.update_task(task_id, extra_context=extra_ctx)
                self.db.add_event(
                    task_id,
                    "MR_PRODUCT_REPLIED",
                    f"收到 {len(confirmed)} 条 MR 评审产品确认回复（已自动填入修复口径）：{preview[:260]}",
                )
                if task:
                    url = f"{self.config.server.base_url.rstrip('/')}/#task-{task_id}"
                    self.notifier.send(
                        f"【MR 评审产品已回复 · 可合并修复】#{task['zentao_id']} {task['title']}\n"
                        f"{preview[:300]}\n\n"
                        f"👉 已自动写入 MR 评审「产品确认口径」，可前往控制台一次性勾选要改的评论合并修复：\n"
                        f"控制台：{url}"
                    )
            else:
                self.db.add_event(
                    task_id,
                    "PRODUCT_REPLIED",
                    f"收到 {len(confirmed)} 条产品确认回复：{preview[:260]}",
                )
                if self.config.product_qa.auto_resume_on_reply and not self.runner.is_running(task_id):
                    resume_msg = format_replies_for_plan_resume(
                        inquiry=updated, replies=confirmed
                    )
                    self.runner.chat_plan(task_id, message=resume_msg, fresh_session=False)
                    self.db.update_inquiry(inquiry_id, status="REPLIED_DONE")
                    updated = self.db.get_inquiry(inquiry_id) or updated
        elif unconfirmed and task:
            # 私聊模式下收到未引用的新消息：防串单，发傻妞提醒人工点确认
            preview = "\n".join(f"- {r['sender']}: {r['content'][:100]}" for r in unconfirmed)
            self.db.add_event(
                task_id,
                "PRODUCT_DM_UNCONFIRMED",
                f"私聊收到 {len(unconfirmed)} 条未引用消息（防串单已挂起待你确认）：{preview[:200]}",
            )
            url = f"{self.config.server.base_url.rstrip('/')}/#task-{task_id}"
            if is_mr_qa:
                self.notifier.send(
                    f"【收到 MR 评审产品私聊·请确认】#{task['zentao_id']} {task['title']}\n"
                    f"{preview}\n\n"
                    f"👉 请前往控制台 MR 评审「问产品」面板确认吸收到产品口径，再一次性合并修复：\n"
                    f"控制台：{url}"
                )
            else:
                self.notifier.send(
                    f"【收到产品私聊·请确认是否本单】#{task['zentao_id']} {task['title']}\n"
                    f"{preview}\n\n"
                    f"👉 引用本条回复「吸收产品回复」即可直接吸收并续聊更新方案\n"
                    f"控制台：{url}"
                )

        return {
            "new_confirmed": len(confirmed),
            "new_unconfirmed": len(unconfirmed),
            "inquiry": updated,
        }

    def _loop(self) -> None:
        interval = max(30, int(self.config.product_qa.poll_interval_sec))
        while not self._stop_ev.wait(timeout=interval):
            waiting = self.db.list_waiting_inquiries()
            for inq in waiting:
                if self._stop_ev.is_set():
                    break
                try:
                    self.poll_one(inq["id"])
                except Exception as exc:
                    self.db.update_inquiry(
                        inq["id"],
                        last_polled_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                        error_message=str(exc)[:400],
                    )
