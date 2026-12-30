"""钉钉专属控制群 0 AI 额度轮询与全流程交互控制引擎。

目标：不打开 HTML 网页，在专属钉钉群内通过「引用回复通知卡」或短指令完成整条研发生命周期流转：
- 全局：帮助 / 列表 / 待办 / 额度 / 仓库 / 录单 <编号> [项目] [说明]
- 查看：状态 / 看方案 / 看审查 / 看自测 / 看构建 / 看草稿
- 闸门A：续聊 <内容> / 新会话 <内容> / 问产品 [群|私聊] / 批准 [unit_only|auto_local|manual_local] [说明]
  （支持直接引用闸门A通知回复文字或发截图，图片自动通过 dws download-media 落盘喂给 AI 看图）
- 自测/审查：通过 <证据> / 打回 <问题> / 修复 [说明] / 忽略 [理由]
- 闸门B：预览 / 确认交付 [不写禅道] [全部] / 强行交付 <理由>
- 评审闭环：拉评审 / 合并修复 [说明] / 强行合并修复 [说明]
- 控制：中止 / 重跑 <阶段> [说明] / 调预算 <金额> / 释放仓库 / 取消
"""

from __future__ import annotations

from mt_pipeline import openspec_flow

import json
import re
import threading
import time
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from mt_pipeline.config import AppConfig
from mt_pipeline.db import Database
from mt_pipeline import rework
from mt_pipeline.gates import evaluate_proof_of_work
from mt_pipeline.stage_results import current_selftest, ignore_review_blocker, selftest_blocker, unit_only_blocker
from mt_pipeline.models import TaskStatus
from mt_pipeline.mr_watch import format_mr_comments_brief
from mt_pipeline.multi_repo import (
    collect_task_changed_files,
    format_task_repos_display,
)
from mt_pipeline.master_release import (
    derive_task_release_status,
    format_master_release_markdown,
)
from mt_pipeline.notifier import BOT_MSG_PREFIX, ShaniuNotifier
from mt_pipeline.product_qa import (
    ProductQAError,
    _run_dws,
    adapt_draft_content_for_channel,
    create_task_group,
    format_replies_for_plan_resume,
    get_dingtalk_user_by_id,
    get_self_dingtalk_info,
    search_dingtalk_users,
    send_inquiry_message,
)
from mt_pipeline.repo_pool import list_changed_relative_paths
from mt_pipeline.sql_risk import build_sql_release_plan
from mt_pipeline.workspace import TaskWorkspace
from mt_pipeline.zentao import (
    ZentaoError,
    infer_project_from_title,
    parse_zentao_ref,
    scan_assigned_to_me,
)

WAIT_HUMAN_STATUSES = {
    TaskStatus.WAIT_PLAN_APPROVAL.value,
    TaskStatus.WAIT_MANUAL_SELFTEST.value,
    TaskStatus.WAIT_REVIEW_DECISION.value,
    TaskStatus.WAIT_MR_APPROVAL.value,
}

STATUS_ZH = {
    "QUEUED": "排队中",
    "INTAKE": "接单中",
    "CLARIFYING": "需求解读中",
    "ANALYZING": "方案分析中",
    "WAIT_PLAN_APPROVAL": "待审方案(闸门A)",
    "IMPLEMENTING": "编码实现中",
    "BUILDING_TESTING": "构建单测中",
    "SELFTESTING": "本地自测中",
    "WAIT_MANUAL_SELFTEST": "待人工自测",
    "REVIEWING": "独立审查中",
    "WAIT_REVIEW_DECISION": "审查阻断待决策",
    "DRAFTING_MR": "起草MR中",
    "WAIT_MR_APPROVAL": "待审交付(闸门B)",
    "DELIVERING": "交付执行中",
    "DELIVERED": "已交付",
    "FAILED": "中断失败",
    "CANCELLED": "已取消",
    "MANUAL_TAKEOVER": "人工接管",
}


class DingTalkControlError(RuntimeError):
    pass


def _is_active_task(task: Dict[str, Any]) -> bool:
    """判断任务是否仍需关注：未终结任务，以及已建 MR 但仍占着仓库锁或开启 MR 评审监听的交付单。"""
    st = task.get("status")
    if st in (TaskStatus.CANCELLED, TaskStatus.MANUAL_TAKEOVER):
        return False
    if st == TaskStatus.DELIVERED.value:
        watch = (task.get("extra_context") or {}).get("mr_watch") or {}
        return bool(
            task.get("repo_slot")
            or watch.get("enabled")
            or watch.get("pending_comments")
        )
    return True


def _task_status_label(
    task: Dict[str, Any], promoted_zentao_ids: Optional[List[str]] = None
) -> str:
    """面向群内列表/状态展示的中文状态标签（区分已交付·待测、已提Master与已上线）。"""
    st = str(task.get("status") or "")
    if st == TaskStatus.DELIVERED.value:
        _, rel_lbl = derive_task_release_status(task, promoted_zentao_ids)
        if rel_lbl:
            return rel_lbl
    return STATUS_ZH.get(st, st)


def format_next_actions_menu(
    status: str, zentao_id: str = "", *, compact: bool = False
) -> str:
    """按任务当前状态生成统一的编号操作菜单（0 AI 额度，单一事实源）。"""
    ref_tip = f"直接引用回复编号或发 `#{zentao_id} 编号`" if zentao_id else "直接引用回复编号"
    if status == TaskStatus.WAIT_PLAN_APPROVAL.value:
        if compact:
            return "1=批准开工 | 2=看方案 | 3=问产品 | 4=批准(仅单测)（或直接引用说修改意见/发图）"
        return (
            f"👉 {ref_tip}（也可直接引用说修改意见/发图续聊）：\n"
            "1. 批准开工\n"
            "2. 看完整方案\n"
            "3. 问产品\n"
            "4. 批准开工（仅单测 unit_only）"
        )
    if status == TaskStatus.WAIT_MANUAL_SELFTEST.value:
        if compact:
            return "1=自测通过 | 2=看自测（有问题直接引用回复文字/截图打回）"
        return (
            f"👉 {ref_tip}（测出问题可直接引用说现象/发图打回）：\n"
            "1. 自测通过，起草 MR\n"
            "2. 看自测报告"
        )
    if status == TaskStatus.WAIT_REVIEW_DECISION.value:
        if compact:
            return "1=回炉修复 | 2=忽略阻断 | 3=看审查（或直接引用说修改意见/发图）"
        return (
            f"👉 {ref_tip}（也可直接引用说修改意见/发图回炉修复）：\n"
            "1. 按审查意见回炉修复\n"
            "2. 忽略阻断，继续下一步（还没自测就先自测，测过则起草 MR）\n"
            "3. 看完整审查报告"
        )
    if status == TaskStatus.WAIT_MR_APPROVAL.value:
        if compact:
            return "1=确认交付 | 2=看草稿 | 3=交付不写禅道 | 4=预检"
        return (
            f"👉 {ref_tip}：\n"
            "1. 确认交付（提交 + 建 MR + 写禅道）\n"
            "2. 看完整草稿\n"
            "3. 确认交付（只建 MR，不写禅道）\n"
            "4. 预检（dry-run，不提交）"
        )
    if status == TaskStatus.DELIVERED.value:
        if compact:
            return "1=拉评审 | 2=AI只读核实 | 3=合并修复 | 4=释放仓库（有评论时可直接引用说改哪几条）"
        return (
            f"👉 {ref_tip}（已有评论时也可直接引用回复要改的序号/意见）：\n"
            "1. 拉取 MR 评审评论\n"
            "2. AI 只读核实评论（不改代码，逐条给改/不改建议）\n"
            "3. 合并修复待处理评审评论\n"
            "4. 释放仓库锁"
        )
    if status == TaskStatus.FAILED.value:
        if compact:
            return "1=继续重跑 | 2=放开预算不限 | 3=看状态报错"
        return (
            f"👉 {ref_tip}：\n"
            "1. 继续重跑当前中断阶段\n"
            "2. 放开预算不限\n"
            "3. 查看状态与报错详情"
        )
    if status == TaskStatus.MANUAL_TAKEOVER:
        return "人工接管，仅可查看历史记录"
    if status == TaskStatus.CANCELLED.value:
        return "发 `录单 <单号>` 重新入台" if compact else f"👉 已取消，如需重做请发 `录单 {zentao_id or '<单号>'}`"
    if compact:
        return "1=看状态 | 2=中止"
    return (
        f"👉 {ref_tip}：\n"
        "1. 查看最新状态\n"
        "2. 中止当前步骤"
    )


def _strip_leading_at_mentions(text: str) -> str:
    """剥离钉钉引用机器人消息时自动带上的行首 @机器人名 / <@openId> 前缀。"""
    s = (text or "").strip()
    while True:
        # 兼容钉钉常见 @昵称（不含空白）或 <@xxx> 占位符
        new_s = re.sub(r"^(?:<@[^>]+>|@[^\s@]+)\s*", "", s, count=1)
        if new_s == s:
            break
        s = new_s.strip()
    return s


def _extract_zentao_id_from_text(text: str) -> str:
    """从消息或引用原文提取禅道编号（如 #10001 / #10001状态 / task-10001 / bug-20096 / task-view-10001.html）。"""
    s = (text or "").strip()
    if not s:
        return ""
    for pat in (
        r"(?:task|bug)-view-(\d{3,})\.html",
        r"(?:task|bug)[-:_# ]+(\d{3,})(?!\d)",
        r"#(\d{3,})(?!\d)",
    ):
        m = re.search(pat, s, re.IGNORECASE)
        if m:
            return m.group(1)
    # 行首纯数字（保留空白或行尾边界，避免把 "2026年..." 误识别为 #2026）
    m_head = re.match(r"^(\d{4,7})(?:\s+|$)", s)
    if m_head:
        return m_head.group(1)
    return ""


def _strip_leading_task_ref(text: str) -> str:
    """剥离指令开头的 #10001 / task-10001 / 10001 前缀，保留实际命令正文。"""
    s = (text or "").strip()
    s = re.sub(
        r"^(?:https?://\S+(?:task|bug)-view-\d+\.html|(?:task|bug)[-:_# ]*\d+|#\d{3,}|\d{4,7}(?=\s|$))\s*",
        "",
        s,
        count=1,
        flags=re.IGNORECASE,
    )
    return s.strip()


def _extract_media_ids(msg: Dict[str, Any]) -> List[str]:
    """从 dws chat message list 单条消息中尽可能提取图片 mediaId 列表。"""
    ids: List[str] = []

    def _add(val: Any) -> None:
        s = str(val or "").strip()
        if s and s not in ids:
            ids.append(s)

    for k in ("mediaId", "media_id", "resourceId"):
        if msg.get(k):
            _add(msg.get(k))

    for arr_key in ("attachments", "mediaList", "images"):
        arr = msg.get(arr_key)
        if isinstance(arr, list):
            for it in arr:
                if isinstance(it, dict):
                    for k in ("mediaId", "media_id", "resourceId"):
                        if it.get(k):
                            _add(it.get(k))

    raw_content = msg.get("content")
    if isinstance(raw_content, str):
        for m in re.finditer(r'"(?:mediaId|media_id|picURL)"\s*:\s*"([^"]+)"', raw_content):
            val = m.group(1)
            if not val.startswith("http"):
                _add(val)
        # 兼容 dws 返回的 Markdown 图片占位：[图片消息](mediaId=@lQLP...)
        for m in re.finditer(r"mediaId=([^)\s\"'&]+)", raw_content, re.IGNORECASE):
            _add(m.group(1))
        # 兼容全部钉钉 mediaId 前缀（@lA / @lQ / @lP 等；注意 @ 前不要用 \b，因为 = 与 @ 之间无词边界）
        for m in re.finditer(r"(@l[A-Za-z0-9_-]{10,})", raw_content):
            _add(m.group(1))
    return ids


def download_dingtalk_image(
    config: AppConfig,
    *,
    group_id: str,
    message_id: str,
    media_id: str,
    dest_dir: Path,
) -> Optional[Path]:
    """调用 dws-wrapper chat message download-media 下载群内图片到任务 evidence 目录。"""
    dest_dir.mkdir(parents=True, exist_ok=True)
    ts = datetime.now().strftime("%Y%m%d-%H%M%S")
    dest_path = dest_dir / f"dingtalk-{ts}-{uuid.uuid4().hex[:6]}.png"
    try:
        _run_dws(
            config,
            [
                "chat",
                "message",
                "download-media",
                "--type",
                "mediaId",
                "--resource-id",
                media_id,
                "--message-id",
                message_id,
                "--open-conversation-id",
                group_id,
                "--output",
                str(dest_path),
            ],
            timeout=30,
        )
        if dest_path.is_file() and dest_path.stat().st_size > 0:
            return dest_path
    except Exception:
        return None
    return None


def _split_markdown_chunks(
    content: str, *, max_chars: int = 2400, max_chunks: int = 8
) -> List[str]:
    """按 Markdown 章节（## / ###）与段落边界智能切分长文档，适配钉钉左侧机器人分段阅读。"""
    text = (content or "").strip()
    if not text:
        return []
    if len(text) <= max_chars:
        return [text]

    # 先按二级/三级标题拆成章节块，尽量保证每段完整章节不被硬截断
    raw_sections = re.split(r"(?m)(?=^#{1,3}\s+)", text)
    atomic_blocks: List[str] = []
    for sec in raw_sections:
        sec = sec.strip()
        if not sec:
            continue
        if len(sec) <= max_chars:
            atomic_blocks.append(sec)
            continue
        # 单个章节超长时再按段落切
        cur = ""
        for para in sec.split("\n\n"):
            para = para.strip()
            if not para:
                continue
            cand = f"{cur}\n\n{para}" if cur else para
            if len(cand) <= max_chars:
                cur = cand
            else:
                if cur:
                    atomic_blocks.append(cur)
                if len(para) <= max_chars:
                    cur = para
                else:
                    # 单段仍超长（如超大表格）按行切
                    line_buf = ""
                    for ln in para.splitlines():
                        lcand = f"{line_buf}\n{ln}" if line_buf else ln
                        if len(lcand) <= max_chars:
                            line_buf = lcand
                        else:
                            if line_buf:
                                atomic_blocks.append(line_buf)
                            line_buf = ln[:max_chars]
                    cur = line_buf
        if cur:
            atomic_blocks.append(cur)

    # 将相邻小块合并，减少群内刷屏条数
    chunks: List[str] = []
    buf = ""
    for blk in atomic_blocks:
        cand = f"{buf}\n\n{blk}" if buf else blk
        if len(cand) <= max_chars:
            buf = cand
        else:
            if buf:
                chunks.append(buf)
            buf = blk
    if buf:
        chunks.append(buf)

    if len(chunks) > max_chunks:
        kept = chunks[: max_chunks - 1]
        tail_note = f"\n\n...(文档较长，剩余 {len(chunks) - (max_chunks - 1)} 段请点上方排版阅读页查看完整全文)"
        kept.append(chunks[max_chunks - 1][: max(200, max_chars - len(tail_note))] + tail_note)
        return kept
    return chunks


def _help_text() -> str:
    return (
        "【mt-pipeline 钉钉群控指令速查（不用背命令）】\n\n"
        "1️⃣ **跟着编号回数字**：每次任务停下、发 `列表` / `状态` 或没识别到指令时，机器人都会直接列出 `1 / 2 / 3 / 4` 选项，引用那条消息回个数字（或发 `#单号 1`）就能推进。\n"
        "2️⃣ **提意见直接引用说人话**：审方案、人工自测、审查阻断、以及 MR 评审核实后这 4 个场景，直接引用通知/报告回复文字或发截图，不用加指令前缀。\n\n"
        "**平时记住这 4 个词就够了：**\n"
        "- `列表` / `待办`：看当前任务和下一步编号 / 看禅道待办\n"
        "- `录单 <禅道号> [项目]`：新建任务并自动出方案\n"
        "- `额度` / `仓库`：看 AI 剩余额度 / 仓库占用\n"
        "- 进阶维护（按需用）：`#单号 改代码 [unit_only] <问题>`、`#单号 重跑 <阶段>`、`#单号 调预算 不限`、`#单号 切引擎 编码 codex`、`#单号 取消`"
    )


class DingTalkControlPoller:
    """后台 0 AI 额度轮询专属钉钉控制群，把你发出的指令与引用回复直接路由到流水台执行。"""

    def __init__(
        self,
        config: AppConfig,
        db: Database,
        runner: Any,
        notifier: ShaniuNotifier,
        repo_pool: Any,
        mr_poller: Any,
        quota_service: Any = None,
        master_release: Any = None,
    ) -> None:
        self.config = config
        self.db = db
        self.runner = runner
        self.notifier = notifier
        self.repo_pool = repo_pool
        self.mr_poller = mr_poller
        self.quota_service = quota_service
        self.master_release = master_release
        self._stop_ev = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._state_lock = threading.RLock()
        self._self_info_cache: Optional[Dict[str, str]] = None
        self._deferred_reply_ids: set[str] = set()
        self._state = self._load_state()
        # 把所有发往控制群的系统消息 ID 实时登记进 seen_msg_ids，彻底杜绝自触发
        self.notifier.set_group_msg_callback(self.mark_sent_message_id)

    def _state_path(self) -> Path:
        raw = self.config.dingtalk_control.state_file or "data/dingtalk_control_state.json"
        p = Path(raw)
        if not p.is_absolute():
            p = Path(__file__).resolve().parent.parent / p
        return p

    def _load_state(self) -> Dict[str, Any]:
        p = self._state_path()
        now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        default_state = {
            "since_time": now_str,
            "seen_msg_ids": [],
            "last_polled_at": "",
            "last_error": "",
            "handled_count": 0,
        }
        if not p.exists():
            self._save_state_unlocked(default_state)
            return default_state
        try:
            loaded = json.loads(p.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                default_state.update(loaded)
        except Exception:
            pass
        return default_state

    def _save_state_unlocked(self, st: Dict[str, Any]) -> None:
        p = self._state_path()
        p.parent.mkdir(parents=True, exist_ok=True)
        # 控制 seen_msg_ids 体积
        if isinstance(st.get("seen_msg_ids"), list) and len(st["seen_msg_ids"]) > 600:
            st["seen_msg_ids"] = st["seen_msg_ids"][-600:]
        p.write_text(json.dumps(st, ensure_ascii=False, indent=2), encoding="utf-8")

    def mark_sent_message_id(self, msg_id: str) -> None:
        mid = str(msg_id or "").strip()
        if not mid:
            return
        with self._state_lock:
            seen = list(self._state.get("seen_msg_ids") or [])
            if mid not in seen:
                seen.append(mid)
                self._state["seen_msg_ids"] = seen
                self._save_state_unlocked(self._state)

    def get_status(self) -> Dict[str, Any]:
        dc = self.config.dingtalk_control
        with self._state_lock:
            return {
                "enabled": dc.enabled,
                "group_id": dc.group_id,
                "group_name": dc.group_name,
                "webhook_configured": bool((dc.webhook_url or "").strip()),
                "send_md_files": bool(dc.send_md_files),
                "poll_interval_sec": dc.poll_interval_sec,
                "allow_group_deliver": dc.allow_group_deliver,
                "alive": bool(self._thread and self._thread.is_alive()),
                "last_polled_at": self._state.get("last_polled_at", ""),
                "last_error": self._state.get("last_error", ""),
                "handled_count": int(self._state.get("handled_count") or 0),
            }

    def start(self) -> None:
        dc = self.config.dingtalk_control
        if not dc.enabled or not dc.group_id:
            return
        if self._thread and self._thread.is_alive():
            return
        self._thread = threading.Thread(
            target=self._loop, name="mt-dingtalk-control-poller", daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop_ev.set()

    def _get_self_info(self) -> Dict[str, str]:
        if self._self_info_cache is None:
            try:
                self._self_info_cache = get_self_dingtalk_info(self.config)
            except Exception:
                self._self_info_cache = {"user_id": "", "open_id": "", "name": ""}
        return self._self_info_cache

    def _reply(self, text: str, *, ref_msg_id: str = "", ref_sender: str = "") -> None:
        first_line = (text.strip().splitlines() or ["mt-pipeline 回执"])[0]
        self.notifier.send_to_control_group(
            text,
            title=first_line[:48],
            ref_msg_id=ref_msg_id,
            ref_sender=ref_sender,
        )

    def _resolve_task(
        self, raw_text: str, quoted_text: str, *, is_reply: bool = False
    ) -> Tuple[Optional[Dict[str, Any]], str]:
        """按「消息显式单号 -> 引用原文单号 -> 唯一未终结任务」顺序解析目标任务，彻底杜绝串单。"""
        zid = _extract_zentao_id_from_text(raw_text) or _extract_zentao_id_from_text(
            quoted_text
        )
        tasks = self.db.list_tasks(limit=100)
        if zid:
            # 优先匹配未取消任务（同编号多单时取最新）
            for t in tasks:
                if str(t.get("zentao_id")) == zid and t.get("status") != "CANCELLED":
                    return t, ""
            for t in tasks:
                if str(t.get("zentao_id")) == zid:
                    return t, ""
            return None, f"流水台中未找到禅道 #{zid}（可先发送 `录单 {zid}` 入台）"

        # 强防串单：如果是引用回复消息，但引用上下文里解析不到单号，绝不猜测其他任务！
        if is_reply:
            return (
                None,
                "⚠️ 未能从引用消息中识别到禅道单号（已拦截防串单），请显式带上 `#禅道号` 重试（例如 `#10001 调预算 不限`）。",
            )

        # 仅当整个流水台只有 1 条仍需关注的任务（含已建 MR 但未释放仓库/仍在评审中的交付单）时才允许省略单号
        active_tasks = [t for t in tasks if _is_active_task(t)]
        if len(active_tasks) == 1:
            return active_tasks[0], ""
        if len(active_tasks) > 1:
            lines = "\n".join(
                f"- #{t['zentao_id']} [{_task_status_label(t)}] {t['title'][:30]}\n"
                f"  ↳ {format_next_actions_menu(t['status'], compact=True)}"
                for t in active_tasks[:6]
            )
            return (
                None,
                f"当前有 {len(active_tasks)} 个进行中/待处理任务（防串单：发 `#单号 编号` 或引用对应通知回编号）：\n{lines}",
            )
        return None, "未识别到目标任务编号，请引用机器人通知回复或写明 `#禅道号`（发 `列表` 查看全部任务）。"

    def _load_ws(self, task: Dict[str, Any]) -> Optional[TaskWorkspace]:
        if not task.get("workspace_dir"):
            return None
        return TaskWorkspace(
            self.config.paths.agent_workspace_root, task["workspace_dir"]
        )

    # ==================== 指令执行路由 ====================

    def handle_command(
        self,
        *,
        text: str,
        quoted_text: str = "",
        message_id: str = "",
        media_ids: Optional[List[str]] = None,
        is_reply: bool = False,
    ) -> str:
        """解析并执行一条群控制指令，返回要回发到控制群的文本。"""
        raw = (text or "").strip()
        qtext = (quoted_text or "").strip()
        mids = list(media_ids or [])

        if not raw and not mids:
            return ""
        # 严格跳过系统回执消息
        if raw.startswith(BOT_MSG_PREFIX) or raw.startswith("🤖 [mt]"):
            return ""

        # 钉钉引用机器人回复时会自动在开头加 "@机器人名 "，必须先剥离再路由指令
        raw = _strip_leading_at_mentions(raw)
        if not raw and not mids:
            return ""

        cmd_body = _strip_leading_task_ref(raw)
        low = cmd_body.lower()

        # ---------- 1. 全局指令 ----------
        if low in ("帮助", "help", "?", "？", "指令", "菜单"):
            return _help_text()

        if low in ("列表", "任务", "任务列表", "ls", "list"):
            return self._cmd_list_tasks()

        if low in ("待办", "禅道待办", "inbox"):
            return self._cmd_zentao_inbox()

        if low in ("额度", "套餐", "quota", "quotas"):
            return self._cmd_quotas()

        if low in ("仓库", "仓库池", "repos"):
            return self._cmd_repos()

        m_create = re.match(
            r"^(?:(?:录单|接单)\s*(?=\d|(?:task|bug)|https?://)|(?:录单|接单|新建|create)\s+)(.+)$",
            raw,
            re.IGNORECASE | re.DOTALL,
        )
        if m_create:
            return self._cmd_create_task(m_create.group(1).strip())

        # 支持任意单号（含未在流水台录单的手工 MR）直接触发提 Master + ODC 工单
        mr_rel_cmd = self._parse_master_release_cmd(cmd_body)
        if mr_rel_cmd is not None:
            explicit_zid = _extract_zentao_id_from_text(
                raw
            ) or _extract_zentao_id_from_text(qtext)
            if explicit_zid:
                dry_flag, strat_ov = mr_rel_cmd
                typed_ref = re.search(
                    rf"(task|bug)(?:-view-|[-_:#\s]*){explicit_zid}(?!\d)",
                    f"{raw} {qtext}", re.IGNORECASE,
                )
                return self._cmd_master_release(
                    explicit_zid,
                    item_type=typed_ref.group(1).lower() if typed_ref else "",
                    dry_run=dry_flag,
                    strategy_override=strat_ov,
                )

        # ---------- 2. 任务级指令（解析目标任务） ----------
        task, err_msg = self._resolve_task(raw, qtext, is_reply=is_reply)
        if not task:
            # 引用消息、显式单号、或多任务歧义防串单提示均直接返回清晰原因
            if is_reply or qtext or _extract_zentao_id_from_text(raw) or "防串单" in err_msg:
                return err_msg
            return f"未识别指令：{raw[:40]}\n发送 `帮助` 查看全部可用指令。"

        tid = int(task["id"])
        zid = task["zentao_id"]
        st = task["status"]

        # 编号快捷操作（仅匹配独立单个数字 1~4 或「选1~选4」，绝不与「1、xxx 2、xxx」多条反馈冲突）
        m_choice = re.match(r"^(?:选\s*)?([1-4])$", cmd_body)
        if m_choice and not mids and st != TaskStatus.MANUAL_TAKEOVER:
            chosen_reply = self._dispatch_numbered_choice(
                task,
                int(m_choice.group(1)),
                message_id=message_id,
                media_ids=mids,
            )
            if chosen_reply:
                return chosen_reply

        # 只读查看类
        if low in ("状态", "详情", "status"):
            return self._cmd_task_status(task)
        if low in ("看需求", "需求解读", "需求", "requirement", "clarify"):
            return self._cmd_view_doc(task, "requirement", "需求解读与流程图 (requirement.md)")
        if low in ("看方案", "方案", "plan"):
            return self._cmd_view_doc(task, "plan", "实施方案 (plan.md)")
        if low in ("看审查", "审查", "review"):
            return self._cmd_view_doc(task, "review", "独立审查报告 (code-review.md)")
        if low in ("看自测", "自测", "selftest"):
            return self._cmd_view_doc(task, "selftest", "自测报告 (selftest-report.md)")
        if low in ("看测试数据", "看造数", "测试数据", "selftest_data"):
            return self._cmd_view_doc(
                task, "selftest_data", "测试数据准备清单 (selftest-data.md)"
            )
        if low in ("看构建", "构建", "build"):
            return self._cmd_view_doc(task, "build_test", "构建单测报告 (build-test-report.md)")
        if low in ("看草稿", "草稿", "draft"):
            return self._cmd_view_draft(task)
        if low in ("看核实", "核实报告", "mr核实", "triage-report"):
            return self._cmd_view_doc(task, "mr_triage", "MR 评审核实报告 (mr-triage.md)")

        if st == TaskStatus.MANUAL_TAKEOVER:
            return f"#{zid} 已由人工接管，仅可查看历史记录"

        # 运维控制类
        if low in ("中止", "停止", "stop"):
            return self._cmd_stop(task)

        m_budget = re.match(
            r"^(?:(?:调预算|加预算)\s*|(?:预算|budget)\s+)(.+)$",
            cmd_body,
            re.IGNORECASE,
        )
        if m_budget:
            return self._cmd_budget(task, m_budget.group(1).strip())

        m_engine = re.match(
            r"^(?:(?:切引擎|换引擎|切模型|换模型)\s*|(?:引擎|engine)\s+)(.+)$",
            cmd_body,
            re.IGNORECASE,
        )
        if m_engine:
            return self._cmd_switch_engine(task, m_engine.group(1).strip())

        if low in ("释放仓库", "释放锁", "release"):
            return self._cmd_release_slot(task)

        if mr_rel_cmd is not None:
            dry_flag, strat_ov = mr_rel_cmd
            return self._cmd_master_release(
                str(task["zentao_id"]),
                item_type=str(task.get("item_type") or "task"),
                dry_run=dry_flag,
                strategy_override=strat_ov,
            )

        if low in ("取消", "取消任务", "cancel"):
            return self._cmd_cancel(task)

        m_retry = re.match(
            r"^(?:重跑\s*|retry\s+)(intake|clarify|analyze|implement|build_test|selftest|review|draft_mr)(?:\s+([\s\S]+))?$",
            cmd_body,
            re.IGNORECASE,
        )
        if m_retry:
            return self._cmd_retry(
                task,
                m_retry.group(1).lower(),
                (m_retry.group(2) or "").strip(),
                message_id=message_id,
                media_ids=mids,
            )

        # 中断失败状态快捷指令：「继续 / 重试 / 重跑 [说明]」直接续跑当前中断阶段，免输阶段名
        m_continue = re.match(r"^(?:继续|重试|重跑|continue|resume)(?:\s+([\s\S]+))?$", cmd_body, re.IGNORECASE)
        if m_continue and st == TaskStatus.FAILED.value:
            cur_stage = str(task.get("current_stage") or "implement")
            if cur_stage not in ("intake", "clarify", "analyze", "implement", "build_test", "selftest", "review", "draft_mr"):
                cur_stage = "implement"
            return self._cmd_retry(
                task,
                cur_stage,
                (m_continue.group(1) or "").strip(),
                message_id=message_id,
                media_ids=mids,
            )

        # MR 评审闭环指令
        if low in ("拉评审", "拉评论", "查评论", "poll"):
            return self._cmd_poll_mr(task)

        m_mr_triage = re.match(
            r"^(?:(?:核实评审|核实评论|评审核实|只读核实)\s*([\s\S]*)|(?:核实|triage)(?:\s+([\s\S]+))?)$",
            cmd_body,
            re.IGNORECASE,
        )
        if m_mr_triage and st == TaskStatus.DELIVERED.value:
            tri_note = (
                m_mr_triage.group(1)
                if m_mr_triage.group(1) is not None
                else (m_mr_triage.group(2) or "")
            ).strip()
            return self._cmd_triage_mr(
                task,
                extra_note=tri_note,
                message_id=message_id,
                media_ids=mids,
            )

        m_code_fb = re.match(
            r"^(?:改代码|代码意见|提意见改代码|codefix)(?:\s+([\s\S]+))?$",
            cmd_body,
            re.IGNORECASE,
        )
        if m_code_fb:
            return self._cmd_code_feedback(
                task,
                (m_code_fb.group(1) or "").strip(),
                message_id=message_id,
                media_ids=mids,
            )

        m_mr_fix = re.match(r"^(强行)?(?:合并修复|修评审|修评论)(?:\s*([\s\S]+))?$", cmd_body)
        if m_mr_fix:
            return self._cmd_fix_mr(
                task,
                extra_note=(m_mr_fix.group(2) or "").strip(),
                override_escalation=bool(m_mr_fix.group(1)),
                message_id=message_id,
                media_ids=mids,
            )

        # 闸门 A：批准方案（保留短词后空白边界，避免「同意的话...」误触发开工）
        m_approve = re.match(
            r"^(?:批准方案\s*([\s\S]*)|(?:批准|同意|开工|approve)(?:\s+([\s\S]+))?)$",
            cmd_body,
            re.IGNORECASE,
        )
        if m_approve:
            approve_arg = (m_approve.group(1) if m_approve.group(1) is not None else (m_approve.group(2) or "")).strip()
            return self._cmd_approve_plan(
                task,
                approve_arg,
                message_id=message_id,
                media_ids=mids,
            )

        # 闸门 A：选产品/选测试/发送产品确认/吸收产品私聊回复
        m_pick_contact = re.match(r"^(选产品|改选产品|选测试|改选测试)\s*(.+)$", cmd_body)
        if m_pick_contact:
            role = "tester" if "测试" in m_pick_contact.group(1) else "product"
            return self._cmd_pick_contact(task, role=role, arg_str=m_pick_contact.group(2).strip())

        m_absorb = re.match(
            r"^(?:吸收产品回复|吸收回复|确认产品回复)(?:\s*([\s\S]+))?$",
            cmd_body,
        )
        if m_absorb:
            return self._cmd_absorb_product_replies(
                task,
                extra_note=(m_absorb.group(1) or "").strip(),
                message_id=message_id,
                media_ids=mids,
            )

        m_ask_prod = re.match(r"^(?:问产品|发产品|询问产品)(?:\s*(群|群聊|私聊|dm|group))?$", cmd_body, re.IGNORECASE)
        if m_ask_prod:
            ch_arg = (m_ask_prod.group(1) or "").lower()
            ch = "dm" if ch_arg in ("私聊", "dm") else ("group" if ch_arg in ("群", "群聊", "group") else "")
            return self._cmd_ask_product(task, channel_override=ch)

        # 人工自测确认（manual_local）
        m_self_pass = re.match(r"^(?:自测通过|通过)\s*([\s\S]*)$", cmd_body)
        if m_self_pass and st == TaskStatus.WAIT_MANUAL_SELFTEST.value:
            note = m_self_pass.group(1).strip() or "钉钉群内确认本地自测通过"
            return self._cmd_manual_selftest(
                task,
                passed=True,
                evidence=note,
                message_id=message_id,
                media_ids=mids,
            )

        m_self_rej = re.match(r"^(?:自测打回|自测失败|打回)(?:\s*([\s\S]+))?$", cmd_body)
        if m_self_rej and st == TaskStatus.WAIT_MANUAL_SELFTEST.value and ((m_self_rej.group(1) or "").strip() or mids):
            return self._cmd_manual_selftest(
                task,
                passed=False,
                evidence=(m_self_rej.group(1) or "").strip(),
                message_id=message_id,
                media_ids=mids,
            )

        # 独立审查阻断决策（「忽略」短词保留空白边界，避免「忽略大小写有bug」误跳过阻断）
        m_rev_fix = re.match(
            r"^(?:(?:回炉修复|审查修复|修复)\s*([\s\S]*)|fix(?:\s+([\s\S]+))?)$",
            cmd_body,
            re.IGNORECASE,
        )
        if m_rev_fix and st in (TaskStatus.WAIT_REVIEW_DECISION.value, TaskStatus.FAILED.value):
            fix_note = (m_rev_fix.group(1) if m_rev_fix.group(1) is not None else (m_rev_fix.group(2) or "")).strip()
            return self._cmd_review_decision(
                task,
                "fix",
                fix_note,
                message_id=message_id,
                media_ids=mids,
            )

        m_rev_ign = re.match(
            r"^(?:忽略阻断\s*([\s\S]*)|(?:忽略|ignore)(?:\s+([\s\S]+))?)$",
            cmd_body,
            re.IGNORECASE,
        )
        if m_rev_ign and st in (TaskStatus.WAIT_REVIEW_DECISION.value, TaskStatus.FAILED.value):
            ign_note = (m_rev_ign.group(1) if m_rev_ign.group(1) is not None else (m_rev_ign.group(2) or "")).strip()
            return self._cmd_review_decision(
                task,
                "ignore",
                ign_note,
                message_id=message_id,
                media_ids=mids,
            )

        # 闸门 B：dry-run 预览与最终交付
        if low in ("预览", "预检", "dry-run", "dryrun"):
            return self._cmd_deliver_mr(task, dry_run_only=True)

        m_deliver = re.match(r"^(确认交付|强行交付)(?:\s*([\s\S]+))?$", cmd_body)
        if m_deliver:
            is_force = m_deliver.group(1) == "强行交付"
            rest = (m_deliver.group(2) or "").strip()
            write_zt = "不写禅道" not in rest
            include_all = "全部" in rest
            reason = rest.replace("不写禅道", "").replace("全部", "").strip()
            return self._cmd_deliver_mr(
                task,
                dry_run_only=False,
                write_zentao_note=write_zt,
                force_ignore_pow=is_force,
                force_reason=reason,
                include_all_files=include_all,
            )

        # 显式续聊 / 新会话重分析
        m_chat = re.match(r"^(续聊|新会话|重分析)\s*([\s\S]*)$", cmd_body)
        if m_chat:
            fresh = m_chat.group(1) in ("新会话", "重分析")
            return self._cmd_chat_plan(
                task,
                message=m_chat.group(2).strip(),
                fresh_session=fresh,
                message_id=message_id,
                media_ids=mids,
            )

        # 智能兜底 1：闸门 A 方案审批阶段，直接把文字/截图当作方案续聊
        if st == TaskStatus.WAIT_PLAN_APPROVAL.value and (cmd_body or mids):
            return self._cmd_chat_plan(
                task,
                message=cmd_body,
                fresh_session=False,
                message_id=message_id,
                media_ids=mids,
            )

        # 智能兜底 2：人工自测阶段，引用通知回复问题文字/截图，直接打回修复
        if st == TaskStatus.WAIT_MANUAL_SELFTEST.value and is_reply and (cmd_body or mids):
            return self._cmd_manual_selftest(
                task,
                passed=False,
                evidence=cmd_body,
                message_id=message_id,
                media_ids=mids,
            )

        # 智能兜底 3：审查阻断待决策阶段，引用通知或审查报告回复文字/截图，直接触发回炉修复
        if st == TaskStatus.WAIT_REVIEW_DECISION.value and is_reply and (cmd_body or mids):
            return self._cmd_review_decision(
                task,
                "fix",
                cmd_body,
                message_id=message_id,
                media_ids=mids,
            )

        # 智能兜底 4：已交付且存在待处理 MR 评论时，引用核实报告或评论清单回复人话/截图（如「只改 2、3、4、6」），按筛选意见定向修复
        if st == TaskStatus.DELIVERED.value and is_reply and (cmd_body or mids):
            pending_mr = ((task.get("extra_context") or {}).get("mr_watch") or {}).get("pending_comments") or []
            if pending_mr:
                return self._cmd_fix_mr(
                    task,
                    extra_note=cmd_body,
                    override_escalation=False,
                    message_id=message_id,
                    media_ids=mids,
                )

        return (
            f"未匹配到任务 #{zid}（当前状态：{STATUS_ZH.get(st, st)}）的操作。\n"
            f"{format_next_actions_menu(st, zid)}"
        )

    def _dispatch_numbered_choice(
        self,
        task: Dict[str, Any],
        choice: int,
        *,
        message_id: str = "",
        media_ids: Optional[List[str]] = None,
    ) -> str:
        """把各状态下的编号回复（1/2/3/4）直接映射到对应动作，免记命令名。"""
        st = task["status"]
        mids = list(media_ids or [])

        if st == TaskStatus.WAIT_PLAN_APPROVAL.value:
            if choice == 1:
                return self._cmd_approve_plan(task, "", message_id=message_id, media_ids=mids)
            if choice == 2:
                return self._cmd_view_doc(task, "plan", "实施方案 (plan.md)")
            if choice == 3:
                return self._cmd_ask_product(task, channel_override="")
            if choice == 4:
                return self._cmd_approve_plan(task, "unit_only", message_id=message_id, media_ids=mids)

        elif st == TaskStatus.WAIT_MANUAL_SELFTEST.value:
            if choice == 1:
                return self._cmd_manual_selftest(
                    task,
                    passed=True,
                    evidence="钉钉群内确认本地自测通过",
                    message_id=message_id,
                    media_ids=mids,
                )
            if choice == 2:
                return self._cmd_view_doc(task, "selftest", "自测报告 (selftest-report.md)")

        elif st == TaskStatus.WAIT_REVIEW_DECISION.value:
            if choice == 1:
                return self._cmd_review_decision(task, "fix", "", message_id=message_id, media_ids=mids)
            if choice == 2:
                return self._cmd_review_decision(task, "ignore", "", message_id=message_id, media_ids=mids)
            if choice == 3:
                return self._cmd_view_doc(task, "review", "独立审查报告 (code-review.md)")

        elif st == TaskStatus.WAIT_MR_APPROVAL.value:
            if choice == 1:
                return self._cmd_deliver_mr(task, dry_run_only=False, write_zentao_note=True)
            if choice == 2:
                return self._cmd_view_draft(task)
            if choice == 3:
                return self._cmd_deliver_mr(task, dry_run_only=False, write_zentao_note=False)
            if choice == 4:
                return self._cmd_deliver_mr(task, dry_run_only=True)

        elif st == TaskStatus.DELIVERED.value:
            if choice == 1:
                return self._cmd_poll_mr(task)
            if choice == 2:
                return self._cmd_triage_mr(
                    task,
                    extra_note="",
                    message_id=message_id,
                    media_ids=mids,
                )
            if choice == 3:
                return self._cmd_fix_mr(
                    task,
                    extra_note="",
                    override_escalation=False,
                    message_id=message_id,
                    media_ids=mids,
                )
            if choice == 4:
                return self._cmd_release_slot(task)

        elif st == TaskStatus.FAILED.value:
            if choice == 1:
                cur_stage = str(task.get("current_stage") or "implement")
                if cur_stage not in ("intake", "analyze", "implement", "build_test", "selftest", "review", "draft_mr"):
                    cur_stage = "implement"
                return self._cmd_retry(task, cur_stage, "", message_id=message_id, media_ids=mids)
            if choice == 2:
                return self._cmd_budget(task, "不限")
            if choice == 3:
                return self._cmd_task_status(task)

        elif st != TaskStatus.CANCELLED.value:
            if choice == 1:
                return self._cmd_task_status(task)
            if choice == 2:
                return self._cmd_stop(task)

        return ""

    # ==================== 各类指令实现 ====================

    def _cmd_list_tasks(self) -> str:
        tasks = self.db.list_tasks(limit=20)
        if not tasks:
            return "当前流水台暂无任务。发送 `待办` 查看禅道待办，或 `录单 <编号>` 建单。"
        lines = ["【流水台任务列表（最近 12 条）】"]
        for t in tasks[:12]:
            st_zh = _task_status_label(t)
            run_tag = "⏳ " if self.runner.is_running(t["id"]) else ""
            cost = float(t.get("total_cost_usd") or 0)
            line = (
                f"- {run_tag}#{t['zentao_id']} [{st_zh}] {t['title'][:28]} "
                f"({t.get('repo_slot') or t['project']}, ${cost:.2f})"
            )
            if _is_active_task(t):
                line += f"\n  ↳ {format_next_actions_menu(t['status'], compact=True)}"
            lines.append(line)
        return "\n".join(lines)

    def _cmd_zentao_inbox(self) -> str:
        try:
            res = scan_assigned_to_me(self.config)
        except Exception as exc:
            return f"拉取禅道待办失败：{exc}"
        items = res.get("items") or []
        if not items:
            return "禅道待办池为空（当前无指派给你的未完成 Task/Bug）。"
        lines = [
            f"【指派给我的禅道待办（共 {res.get('total', len(items))} 条，Bug {res.get('bug_count', 0)} / Task {res.get('task_count', 0)}）】"
        ]
        for it in items[:15]:
            tag = "🐛Bug" if it["item_type"] == "bug" else "📌Task"
            lines.append(
                f"- {tag} #{it['zentao_id']} P{it.get('pri', 3)} [{it.get('suggested_project', '')}] {it['title'][:34]}"
            )
        lines.append("\n回复 `录单 <禅道号> [项目] [补充说明]` 即可立即入台分析。")
        return "\n".join(lines)

    def _cmd_quotas(self) -> str:
        if not self.quota_service:
            return "未启用 AI 套餐额度模块。"
        data = self.quota_service.get_quotas(refresh=False)
        lines = [f"【AI 套餐额度（{data.get('fetched_at') or '实时'}）】"]
        for p in data.get("providers") or []:
            title = p.get("title") or p.get("provider")
            if not p.get("ok") and not p.get("groups"):
                lines.append(f"- {title}：异常（{p.get('error', '')[:80]}）")
                continue
            parts = []
            for g in p.get("groups") or []:
                gname = g.get("name") or ""
                b_str = " / ".join(
                    f"{b.get('label', '')} 剩{b.get('remaining_pct', 0):.0f}%({b.get('reset_in_text') or '-'})"
                    for b in (g.get("buckets") or [])
                )
                parts.append(f"{gname}: {b_str}" if gname else b_str)
            lines.append(f"- **{title}**：{' | '.join(parts)}")
        return "\n".join(lines)

    def _cmd_repos(self) -> str:
        slots = self.repo_pool.list_slots_with_live_status()
        if not slots:
            return "仓库池为空。"
        lines = ["【独立仓库池状态】"]
        for r in slots:
            if not r.get("exists"):
                st = "目录缺失"
            elif r.get("lock_task_id"):
                st = f"锁定 #{r.get('lock_zentao_id') or r['lock_task_id']}"
            elif r.get("is_clean"):
                st = "空闲·干净"
            else:
                st = f"未提交({len(r.get('dirty_files') or [])})"
            lines.append(f"- {r['name']} ({r['project']})：{st}")
        return "\n".join(lines)

    def _cmd_create_task(self, arg_str: str) -> str:
        parts = arg_str.split()
        ref = parts[0]
        try:
            item_type, zid, zurl = parse_zentao_ref(
                ref, base_url=self.config.paths.zentao_base_url
            )
        except ZentaoError as exc:
            return f"录单失败：{exc}"

        known_projects = sorted(
            set(list(self.config.projects.keys()) + [r.project for r in self.config.repo_pool])
        )
        project = ""
        notes_parts = parts[1:]
        if notes_parts and notes_parts[0] in known_projects:
            project = notes_parts[0]
            notes_parts = notes_parts[1:]
        user_notes = " ".join(notes_parts).strip()
        if not project:
            project = known_projects[0] if known_projects else "trade_cloud"

        task = self.db.create_task(
            zentao_id=zid,
            item_type=item_type,
            zentao_url=zurl,
            title=f"禅道 {item_type}-{zid}",
            project=project,
            selftest_mode=self.config.pipeline.default_selftest_mode,
            user_notes=user_notes,
            extra_context={"source": "dingtalk_control"},
        )
        self.db.add_event(
            task["id"],
            "TASK_CREATED",
            f"钉钉群控录单：{item_type}-{zid}（项目：{project}）",
        )
        self.runner.start_to_plan_gate(task["id"])
        return (
            f"✅ 已录单 **#{zid}**（项目：`{project}`），正在接单并执行只读方案分析，完成后会自动把方案摘要卡发到本群。"
        )

    def _cmd_task_status(self, task: Dict[str, Any]) -> str:
        tid = int(task["id"])
        st_zh = _task_status_label(task)
        running = "是" if self.runner.is_running(tid) else "否"
        extra = task.get("extra_context") or {}
        override_lim = extra.get("max_task_cost_usd_override")
        lim = float(
            override_lim
            if override_lim is not None
            else (self.config.pipeline.max_task_cost_usd or 0.0)
        )
        lim_text = "不限" if lim <= 0 else f"${lim:.2f}"
        spent = float(task.get("total_cost_usd") or 0)
        events = self.db.list_events(tid, limit=5)
        ev_lines = "\n".join(
            f"- [{e['created_at']}] {e['event_type']}: {e['message'][:90]}"
            for e in events
        )
        err_part = f"\n阻塞原因：{task['error_message'][:300]}" if task.get("error_message") else ""
        stage_labels = [("clarify", "解读"), ("analyze", "方案"), ("implement", "编码"), ("review", "审查"), ("selftest", "自测")]
        eng_summary = " / ".join(
            f"{lbl}={self.runner.resolve_stage_engine(task, sk).engine}"
            for sk, lbl in stage_labels
        )
        return (
            f"【#{task['zentao_id']} {task['title']}】\n"
            f"- 状态：{st_zh} | 运行中：{running} | 阶段：`{task['current_stage']}`\n"
            f"- 项目/仓库：`{format_task_repos_display(task)}`\n"
            f"- 分支：`{task.get('branch_name') or '-'}`\n"
            f"- 引擎：{eng_summary}\n"
            f"- 费用：${spent:.3f} / {lim_text}{err_part}\n\n"
            f"最近事件：\n{ev_lines or '- 暂无'}\n\n"
            f"{format_next_actions_menu(task['status'], task['zentao_id'])}"
        )

    def _cmd_view_doc(self, task: Dict[str, Any], kind: str, title: str) -> str:
        ws = self._load_ws(task)
        if not ws:
            return f"#{task['zentao_id']} 尚未生成工作区产物。"
        path_map = {
            "plan": (ws.plan_path, "plan.md"),
            "review": (ws.review_report_path, "code-review.md"),
            "selftest": (ws.selftest_report_path, "selftest-report.md"),
            "selftest_data": (ws.selftest_data_path, "selftest-data.md"),
            "build_test": (ws.build_test_report_path, "build-test-report.md"),
            "mr_draft": (ws.mr_draft_md_path, "mr-draft.md"),
            "mr_triage": (ws.mr_triage_path, "mr-triage.md"),
        }
        doc_path, suffix = path_map[kind]
        content = (ws.valid_selftest_data() if kind == "selftest_data" else ws.read_text(doc_path)).strip()
        if not content:
            return f"#{task['zentao_id']} 暂无 {title}。"

        tid = int(task["id"])
        zid = task["zentao_id"]
        doc_url = f"{self.config.server.base_url.rstrip('/')}/api/tasks/{tid}/docs/{kind}"

        next_tip = f"\n\n{format_next_actions_menu(task['status'], zid)}"

        # 若显式开启 send_md_files=true，则附加发送 .md 文件；默认 false（全部由左侧机器人分段发全文 + 阅读页链接）
        dc = self.config.dingtalk_control
        if dc.send_md_files and dc.group_id and doc_path.is_file():
            display_name = f"{zid}-{suffix}"
            ok_file, _, _ = self.notifier.send_file_to_control_group(
                doc_path, display_name=display_name
            )
            if ok_file:
                preview = content[:900] + ("\n\n...(完整内容请点开 .md 文档或排版阅读页查看)" if len(content) > 900 else "")
                return (
                    f"📄 已发送完整文档 **`{display_name}`**（共 {len(content)} 字）\n"
                    f"🌐 排版阅读页：{doc_url}\n\n"
                    f"**内容预览：**\n{preview}{next_tip}"
                )

        chunks = _split_markdown_chunks(content, max_chars=2400)
        total = len(chunks)
        if total == 1:
            return f"【#{zid} {title}】\n📄 排版阅读页：{doc_url}\n\n{chunks[0]}{next_tip}"

        # 多段时依次由左侧机器人发出前 N-1 段，最后返回第 N 段由主路由统一发送
        for idx in range(total - 1):
            header = (
                f"【#{zid} {title}（第 {idx + 1}/{total} 段）】\n"
                + (f"📄 排版阅读页（完整表格视图）：{doc_url}\n\n" if idx == 0 else "\n")
            )
            self.notifier.send_to_control_group(
                f"{header}{chunks[idx]}",
                title=f"#{zid} {title} ({idx + 1}/{total})",
            )
            time.sleep(0.25)

        return (
            f"【#{zid} {title}（第 {total}/{total} 段 · 完）】\n\n"
            f"{chunks[-1]}\n\n"
            f"📄 排版阅读页（含完整表格与复制原文）：{doc_url}{next_tip}"
        )

    def _cmd_budget(self, task: Dict[str, Any], arg_str: str) -> str:
        tid = int(task["id"])
        zid = task["zentao_id"]
        valid_stages = ("clarify", "analyze", "implement", "selftest", "review", "draft_mr")
        tokens = arg_str.strip().split()
        if not tokens:
            return "用法：`调预算 15` | `调预算 不限` | `调预算 analyze 5` | `调预算 implement 不限`"

        extra = dict(task.get("extra_context") or {})
        eng_overrides = dict(task.get("engine_overrides") or {})

        # 1. 全局设为不限（总预算 + 全部阶段单轮预算 & 工具上限全部置 0）
        if tokens[0].lower() in ("不限", "全部不限", "无限制", "unlimited", "0", "0.0") and len(tokens) == 1:
            extra["max_task_cost_usd_override"] = 0.0
            for st in valid_stages:
                cur = dict(eng_overrides.get(st) or {})
                cur["max_budget_usd"] = 0.0
                cur["max_tool_calls"] = 0
                eng_overrides[st] = cur
            self.db.update_task(tid, extra_context=extra, engine_overrides=eng_overrides)
            self.db.add_event(tid, "BUDGET_RAISED", "钉钉群控将本任务总预算与各阶段单轮限额全部设为不限(0)")
            return f"✅ #{zid} 已将**总预算**及**全部 5 个阶段单轮费用/工具上限**均设为 **不限 (0)**，即刻生效。"

        # 2. 按阶段调整：调预算 <stage> <usd|不限> [tool_calls]
        stage_key = tokens[0].lower()
        if stage_key in valid_stages:
            if len(tokens) < 2:
                return f"请指定 `{stage_key}` 阶段的金额或「不限」，例如：`#{zid} 调预算 {stage_key} 5` 或 `#{zid} 调预算 {stage_key} 不限`"
            val_tok = tokens[1].lower()
            try:
                usd_val = 0.0 if val_tok in ("不限", "无限制", "unlimited") else max(0.0, float(val_tok))
            except ValueError:
                return f"金额格式不正确：`{tokens[1]}`（请填数字或「不限」）"
            cur = dict(eng_overrides.get(stage_key) or {})
            cur["max_budget_usd"] = usd_val
            tool_desc = ""
            if len(tokens) >= 3:
                tc_tok = tokens[2].lower()
                try:
                    tc_val = 0 if tc_tok in ("不限", "无限制", "unlimited") else max(0, int(tc_tok))
                except ValueError:
                    return f"工具调用次数格式不正确：`{tokens[2]}`（请填整数或「不限」）"
                cur["max_tool_calls"] = tc_val
                tool_desc = f"，工具上限={'不限' if tc_val == 0 else f'{tc_val}次'}"
            elif val_tok in ("不限", "无限制", "unlimited"):
                cur["max_tool_calls"] = 0
                tool_desc = "，工具上限=不限"
            eng_overrides[stage_key] = cur
            self.db.update_task(tid, engine_overrides=eng_overrides)
            usd_desc = "不限" if usd_val == 0 else f"${usd_val:.2f}"
            self.db.add_event(
                tid,
                "BUDGET_RAISED",
                f"钉钉群控调整阶段 [{stage_key}] 限额：单轮费用={usd_desc}{tool_desc}",
            )
            return f"✅ #{zid} 阶段 **`{stage_key}`** 单轮限额已调为：**{usd_desc}**{tool_desc}（即刻生效）。"

        # 3. 调整任务总预算：调预算 15
        try:
            new_lim = max(0.0, float(tokens[0]))
        except ValueError:
            return (
                f"未识别预算参数：`{arg_str}`\n"
                f"示例：`#{zid} 调预算 15`、`#{zid} 调预算 不限`、`#{zid} 调预算 analyze 5`、`#{zid} 调预算 implement 8 150`"
            )
        extra["max_task_cost_usd_override"] = new_lim
        self.db.update_task(tid, extra_context=extra)
        self.db.add_event(tid, "BUDGET_RAISED", f"钉钉群控将本任务总费用上限调整为 ${new_lim:.2f}")
        return f"✅ #{zid} 总费用熔断上限已调至 **${new_lim:.2f}**（当前累计 ${float(task.get('total_cost_usd') or 0):.3f}）。"

    def _cmd_switch_engine(self, task: Dict[str, Any], arg_str: str) -> str:
        tid = int(task["id"])
        zid = task["zentao_id"]
        valid_stages = ("clarify", "analyze", "implement", "selftest", "review", "draft_mr")
        valid_engines = ("claude", "agy", "codex", "mock")
        stage_alias = {
            "clarify": "clarify", "需求解读": "clarify", "需求": "clarify", "解读": "clarify",
            "analyze": "analyze", "方案": "analyze", "分析": "analyze",
            "implement": "implement", "编码": "implement", "实现": "implement", "代码": "implement",
            "selftest": "selftest", "自测": "selftest",
            "review": "review", "审查": "review",
            "draft_mr": "draft_mr", "草稿": "draft_mr", "mr": "draft_mr",
        }
        tokens = arg_str.strip().split()
        if not tokens:
            return (
                f"用法：`#{zid} 切引擎 <方案|编码|自测|审查|草稿|全部> <claude|agy|codex> [模型名]`\n"
                f"或：`#{zid} 切引擎 默认`"
            )

        eng_overrides = dict(task.get("engine_overrides") or {})
        smap = dict(task.get("session_map") or {})

        # 恢复默认
        if tokens[0].lower() in ("默认", "重置", "恢复", "reset", "default"):
            for st in valid_stages:
                cur_ov = dict(eng_overrides.get(st) or {})
                prev_eng = self.runner.resolve_stage_engine(task, st).engine
                cur_ov.pop("engine", None)
                cur_ov.pop("model", None)
                cur_ov.pop("effort", None)
                if cur_ov:
                    eng_overrides[st] = cur_ov
                else:
                    eng_overrides.pop(st, None)
                base_eng = self.runner.resolve_stage_engine({"engine_overrides": {}}, st).engine
                if prev_eng != base_eng:
                    smap.pop(st, None)
            self.db.update_task(tid, engine_overrides=eng_overrides, session_map=smap)
            self.db.add_event(tid, "ENGINE_CHANGED", "钉钉群控恢复全部阶段为默认 AI 引擎")
            return f"✅ #{zid} 已恢复全部阶段为默认 AI 引擎（下一次执行立即生效）。"

        first_low = tokens[0].lower()
        target_stages: List[str] = []
        if first_low in ("全部", "所有", "all"):
            target_stages = list(valid_stages)
            rest = tokens[1:]
        elif first_low in stage_alias:
            target_stages = [stage_alias[first_low]]
            rest = tokens[1:]
        elif first_low in valid_engines:
            # 简写：直接发「切引擎 codex [模型]」，按当前任务状态自动选最可能的下一阶段（默认 implement）
            st_now = task.get("status")
            if st_now in (
                TaskStatus.WAIT_PLAN_APPROVAL.value,
                TaskStatus.WAIT_REVIEW_DECISION.value,
                TaskStatus.WAIT_MANUAL_SELFTEST.value,
            ):
                target_stages = ["implement"]
            elif task.get("current_stage") in valid_stages:
                target_stages = [str(task["current_stage"])]
            else:
                target_stages = ["implement"]
            rest = tokens
        else:
            return (
                f"未识别阶段或引擎：`{tokens[0]}`\n"
                f"示例：`#{zid} 切引擎 编码 codex`、`#{zid} 切引擎 全部 agy`、`#{zid} 切引擎 编码 agy gemini-4-neon-high`"
            )

        if not rest:
            return f"请指定目标引擎（`claude` / `agy` / `codex`），例如：`#{zid} 切引擎 编码 codex`"

        new_engine = rest[0].lower()
        if new_engine not in valid_engines:
            return f"不支持的引擎 `{rest[0]}`，可选：`claude` / `agy` / `codex` / `mock`"
        new_model = " ".join(rest[1:]).strip() if len(rest) > 1 else ""

        changes: List[str] = []
        cleared_sessions: List[str] = []
        for st in target_stages:
            prev_eff = self.runner.resolve_stage_engine(task, st)
            cur_ov = dict(eng_overrides.get(st) or {})
            cur_ov["engine"] = new_engine
            cur_ov["model"] = new_model
            if prev_eff.engine != new_engine:
                cur_ov.pop("effort", None)
                if st in smap:
                    smap.pop(st, None)
                    cleared_sessions.append(st)
            eng_overrides[st] = cur_ov
            mod_tag = f"/{new_model}" if new_model else ""
            changes.append(f"{st}→{new_engine}{mod_tag}")

        self.db.update_task(tid, engine_overrides=eng_overrides, session_map=smap)
        desc = "，".join(changes)
        self.db.add_event(tid, "ENGINE_CHANGED", f"钉钉群控切换引擎：{desc}")
        clear_tip = f"\n（已自动重置 {', '.join(cleared_sessions)} 的旧会话 ID，避免跨引擎 --resume 冲突）" if cleared_sessions else ""
        return f"✅ #{zid} 已切换 AI 引擎：**{desc}**（下一次执行/重跑即刻生效）。{clear_tip}"

    def _cmd_pick_contact(self, task: Dict[str, Any], *, role: str, arg_str: str) -> str:
        tid = int(task["id"])
        zid = task["zentao_id"]
        role_zh = "测试同事" if role == "tester" else "产品同事"
        parts = arg_str.split()
        pick_idx: Optional[int] = None
        if len(parts) >= 2 and parts[-1].isdigit():
            pick_idx = int(parts[-1])
            kw = " ".join(parts[:-1]).strip()
        else:
            kw = arg_str.strip()
        if not kw:
            return f"请填写{role_zh}姓名，例如：`#{zid} 选{'测试' if role == 'tester' else '产品'} 张三`"

        try:
            users = search_dingtalk_users(self.config, kw)
        except ProductQAError as exc:
            return f"搜索钉钉通讯录失败：{exc}"
        if not users:
            return f"未在钉钉通讯录查到「{kw}」，请确认姓名后重试。"

        chosen: Optional[Dict[str, Any]] = None
        if len(users) == 1:
            chosen = users[0]
        elif pick_idx is not None and 1 <= pick_idx <= len(users):
            chosen = users[pick_idx - 1]
        else:
            # 精确同名优先命中
            exact = [u for u in users if (u.get("name") or "").strip() == kw]
            if len(exact) == 1:
                chosen = exact[0]

        if not chosen:
            lines = "\n".join(
                f"{i + 1}. **{u.get('name', '-')}**"
                + (f" · {u['title']}" if u.get("title") else "")
                + (f" ({u['dept']})" if u.get("dept") else "")
                for i, u in enumerate(users[:6])
            )
            cmd_name = "选测试" if role == "tester" else "选产品"
            return f"查到多位匹配同事，请带上序号确认（例如 `#{zid} {cmd_name} {kw} 1`）：\n{lines}"

        inq = self.db.get_latest_inquiry(tid) or self.runner.prepare_product_inquiry(
            tid, only_if_biz_questions=False
        )
        if not inq:
            return f"#{zid} 尚未生成方案，请等方案出炉后再选{role_zh}。"

        if role == "tester":
            self.db.update_inquiry(
                inq["id"],
                tester_name=chosen.get("name") or kw,
                tester_user_id=chosen.get("user_id") or "",
            )
            return f"✅ 已将 #{zid} 的**测试同事**设为 **{chosen.get('name') or kw}**（建专项群时自动拉入）。"

        self.db.update_inquiry(
            inq["id"],
            product_name=chosen.get("name") or kw,
            product_user_id=chosen.get("user_id") or "",
            product_open_id=chosen.get("open_id") or "",
            product_source="manual",
        )
        return f"✅ 已将 #{zid} 的**产品同事**设为 **{chosen.get('name') or kw}**，回复 `#{zid} 问产品` 即可发送业务确认清单。"

    def _cmd_absorb_product_replies(
        self,
        task: Dict[str, Any],
        *,
        extra_note: str,
        message_id: str = "",
        media_ids: Optional[List[str]] = None,
    ) -> str:
        if openspec_flow.enabled(task):
            return "请在网页核对当前 OpenSpec 版本并吸收产品回复。"
        tid = int(task["id"])
        zid = task["zentao_id"]
        if self.runner.is_running(tid):
            return f"#{zid} 正在运行中，请稍候再吸收回复。"
        inq = self.db.get_latest_inquiry(tid)
        if not inq:
            return f"#{zid} 暂无产品沟通单。"

        pending = list(inq.get("pending_replies") or [])
        confirmed_all = list(inq.get("replies") or [])
        chosen = pending if pending else confirmed_all
        if not chosen:
            return f"#{zid} 暂无可吸收的产品回复（可先发 `#{zid} 状态` 确认）。"

        if pending:
            confirmed_all.extend(pending)

        merged_extra, img_cnt = self._append_dingtalk_media(
            task,
            extra_note,
            message_id=message_id,
            media_ids=media_ids,
            default_text="请结合下方附带的钉钉截图更新方案：",
        )
        resume_msg = format_replies_for_plan_resume(
            inquiry=inq, replies=chosen, extra_note=merged_extra
        )
        self.db.update_inquiry(
            inq["id"],
            status="REPLIED_DONE",
            replies=confirmed_all,
            pending_replies=[],
        )
        img_tip = f"（附 {img_cnt} 张图）" if img_cnt else ""
        self.db.add_event(
            tid,
            "PRODUCT_REPLY_ABSORBED",
            f"钉钉群控确认吸收 {len(chosen)} 条产品回复并触发原会话续聊更新方案{img_tip}",
        )
        self.runner.chat_plan(tid, message=resume_msg, fresh_session=False)
        return f"✅ 已吸收 #{zid} 的 {len(chosen)} 条产品回复{img_tip}，正在原会话续聊更新方案，完成后会发新方案卡与 .md 文档到本群。"

    def _cmd_view_draft(self, task: Dict[str, Any]) -> str:
        ws = self._load_ws(task)
        if not ws:
            return f"#{task['zentao_id']} 尚未生成 MR 草稿。"
        draft = ws.read_mr_draft()
        if not (draft.get("mr_title") or draft.get("commit_message") or draft.get("mr_description")):
            return f"#{task['zentao_id']} 当前 MR 草稿为空，请回复 `重跑 draft_mr` 重新生成草稿。"
        if not ws.mr_draft_md_path.is_file() or not ws.read_text(ws.mr_draft_md_path).strip():
            ws.write_text(ws.mr_draft_md_path, ws.render_mr_draft_markdown(draft))
        return self._cmd_view_doc(task, "mr_draft", "MR 交付草稿")

    def _cmd_stop(self, task: Dict[str, Any]) -> str:
        tid = int(task["id"])
        stopped = self.runner.stop_task(tid)
        if stopped:
            self.db.add_event(tid, "TASK_STOP_REQUESTED", "钉钉群控触发中止当前步骤")
            return f"🛑 已向 #{task['zentao_id']} 发送中止信号，当前步骤结束后将停下。"
        return f"#{task['zentao_id']} 当前没有正在运行的步骤。"

    @staticmethod
    def _parse_master_release_cmd(cmd_body: str) -> Optional[Tuple[bool, str]]:
        """解析控制群『提master / 预检master』指令，返回 (dry_run, strategy_override) 或 None。"""
        s = (cmd_body or "").strip()
        if not s:
            return None
        if re.match(r"^(?:预检\s*master|master\s*预检)$", s, re.IGNORECASE):
            return True, ""
        m = re.match(
            r"^(?:提|提到|提交|合|合并|上)\s*master(?:\s+(预检|dry[-_]?run|立即|立即执行|auto|定时|定时执行|timer|手动|手动执行|manual))?$",
            s,
            re.IGNORECASE,
        )
        if not m:
            return None
        opt = (m.group(1) or "").strip().lower()
        if opt in ("预检", "dry-run", "dry_run", "dryrun"):
            return True, ""
        if opt in ("立即", "立即执行", "auto"):
            return False, "AUTO"
        if opt in ("定时", "定时执行", "timer"):
            return False, "TIMER"
        if opt in ("手动", "手动执行", "manual"):
            return False, "MANUAL"
        return False, ""

    def _cmd_master_release(
        self,
        zentao_id: str,
        *,
        item_type: str = "task",
        dry_run: bool = False,
        strategy_override: str = "",
    ) -> str:
        if not self.master_release:
            return "⚠️ 当前未初始化 Master 上线编排器。"
        try:
            report = self.master_release.execute_release(
                zentao_id=zentao_id,
                item_type=item_type,
                trigger_source="钉钉研发控制群手动指令",
                dry_run=dry_run,
                strategy_override=strategy_override,
            )
            return format_master_release_markdown(report)
        except Exception as exc:
            return f"❌ Master 上线执行失败 (`#{zentao_id}`)：{exc}"

    def _cmd_release_slot(self, task: Dict[str, Any]) -> str:
        tid = int(task["id"])
        locked = [r["name"] for r in self.db.list_task_locked_slots(tid)]
        if not locked and task.get("repo_slot"):
            locked = [str(task["repo_slot"])]
        if not locked:
            return f"#{task['zentao_id']} 当前未锁定任何仓库槽位。"
        if self.runner.is_running(tid):
            return f"#{task['zentao_id']} 正在运行中，请先回复 `中止` 再释放仓库锁。"
        self.db.release_all_task_repo_slots(tid)
        for s in locked:
            self.db.release_repo_slot(s, task_id=tid)
            self.repo_pool.unbind_finished_task_on_manual_release(s, tid)
        joined = ", ".join(locked)
        self.db.add_event(tid, "REPO_RELEASED", f"钉钉群控释放仓库槽位 {joined}")
        return f"✅ 已释放仓库槽位 `{joined}`。"

    def _cmd_cancel(self, task: Dict[str, Any]) -> str:
        tid = int(task["id"])
        if self.runner.is_running(tid):
            return f"#{task['zentao_id']} 正在运行中，请先回复 `中止` 再取消。"
        released = self.db.release_all_task_repo_slots(tid)
        if not released and task.get("repo_slot"):
            self.db.release_repo_slot(task["repo_slot"], task_id=tid)
        self.db.update_task(tid, status=TaskStatus.CANCELLED.value, repo_slot=None)
        self.db.add_event(tid, "TASK_CANCELLED", "钉钉群控取消任务并释放仓库锁")
        return f"✅ 已取消任务 #{task['zentao_id']} 并释放仓库锁。"

    def _append_dingtalk_media(
        self,
        task: Dict[str, Any],
        base_text: str,
        *,
        message_id: str = "",
        media_ids: Optional[List[str]] = None,
        default_text: str = "",
    ) -> Tuple[str, int]:
        tid = int(task["id"])
        downloaded_blocks: List[str] = []
        ws = self._load_ws(task)
        if media_ids and ws and message_id and self.config.dingtalk_control.group_id:
            for mid in media_ids[:4]:
                saved = download_dingtalk_image(
                    self.config,
                    group_id=self.config.dingtalk_control.group_id,
                    message_id=message_id,
                    media_id=mid,
                    dest_dir=ws.chat_uploads_dir,
                )
                if saved:
                    downloaded_blocks.append(
                        f"![{saved.name}](/api/tasks/{tid}/attachments/{saved.name})\n"
                        f"- 本地图片路径：`{saved}`"
                    )
        text = (base_text or "").strip()
        if not downloaded_blocks:
            return text, 0
        # 下载成功后清理掉 dws 原始的 [图片消息](mediaId=...) 占位文本，只保留本地文件路径
        text = re.sub(r"\[图片消息\]\(mediaId=[^)]+\)", "", text, flags=re.IGNORECASE).strip()
        merged = text or default_text
        block = (
            f"### 附带图片（共 {len(downloaded_blocks)} 张，请使用 Read 工具查看本地图片路径中的截图内容）\n\n"
            + "\n\n".join(downloaded_blocks)
        )
        merged = f"{merged}\n\n{block}" if merged else block
        return merged, len(downloaded_blocks)

    def _cmd_retry(
        self,
        task: Dict[str, Any],
        stage: str,
        feedback: str,
        *,
        message_id: str = "",
        media_ids: Optional[List[str]] = None,
    ) -> str:
        tid = int(task["id"])
        if self.runner.is_running(tid):
            return f"#{task['zentao_id']} 正在运行中，请先 `中止` 再重跑。"
        merged_fb, img_cnt = self._append_dingtalk_media(
            task,
            feedback,
            message_id=message_id,
            media_ids=media_ids,
            default_text="请查看下方附带的钉钉截图并按要求重跑本阶段：",
        )
        img_tip = f"（附 {img_cnt} 张图）" if img_cnt else ""
        self.db.add_event(tid, "STAGE_RETRY", f"钉钉群控重跑阶段 [{stage}]{img_tip}：{feedback[:160]}")
        self.runner.retry_from_stage(tid, stage=stage, feedback=merged_fb, resume_session=True)
        return f"🔄 已启动 #{task['zentao_id']} 从 `{stage}` 阶段重跑{img_tip}。"

    def _cmd_chat_plan(
        self,
        task: Dict[str, Any],
        *,
        message: str,
        fresh_session: bool,
        message_id: str = "",
        media_ids: Optional[List[str]] = None,
    ) -> str:
        if openspec_flow.enabled(task):
            return "请回网页核对 OpenSpec 版本后操作，群聊不直接改稿或批准。"
        tid = int(task["id"])
        if self.runner.is_running(tid):
            return f"#{task['zentao_id']} 正在执行中，请等本轮完成或先发 `中止`。"

        final_msg, img_cnt = self._append_dingtalk_media(
            task,
            message,
            message_id=message_id,
            media_ids=media_ids,
            default_text="请查看下方附带的钉钉截图并更新方案：",
        )
        if not final_msg.strip():
            return "请附带文字内容或图片。"

        mode_str = "新会话重分析" if fresh_session else "续聊原会话"
        img_tip = f"（已下载 {img_cnt} 张截图）" if img_cnt else ""
        self.db.add_event(tid, "PLAN_CHAT", f"钉钉群控{mode_str}{img_tip}：{message[:180]}")
        self.runner.chat_plan(tid, message=final_msg, fresh_session=fresh_session)
        return f"💬 已收到 #{task['zentao_id']} 修订意见{img_tip}，正在{mode_str}更新方案，完成后会发新摘要卡到本群。"

    def _cmd_approve_plan(
        self,
        task: Dict[str, Any],
        rest: str,
        *,
        message_id: str = "",
        media_ids: Optional[List[str]] = None,
    ) -> str:
        if openspec_flow.enabled(task):
            return "请回网页核对 OpenSpec 版本后操作，群聊不直接改稿或批准。"
        tid = int(task["id"])
        if self.runner.is_running(tid):
            return f"#{task['zentao_id']} 正在运行中。"
        if task["status"] not in (
            TaskStatus.WAIT_PLAN_APPROVAL.value,
            TaskStatus.FAILED.value,
        ):
            return f"#{task['zentao_id']} 当前状态为 {STATUS_ZH.get(task['status'], task['status'])}，不在闸门 A。"

        # 方案标注了外部 API 时必须明确授权或拒绝，对话里的口头同意不会自动生效。
        rest, denied = re.subn(r"(?:^|(?<=\s))不调外部API(?=\s|$)", "", rest, flags=re.IGNORECASE)
        ws = self._load_ws(task)
        notes = rework.external_api_notes(ws.read_text(ws.plan_path)) if ws else []
        if notes and not denied and not re.search(r"(?:^|\s)允许外部API\s*[=:：]\s*\S", rest, re.IGNORECASE):
            listed = "\n".join(f"- {n}" for n in notes)
            return (
                f"⚠️ #{task['zentao_id']} 方案标注涉及外部 API，尚未批准：\n{listed}\n"
                f"授权：`#{task['zentao_id']} 批准 允许外部API=<具体三方与接口范围>`\n"
                f"不授权：`#{task['zentao_id']} 批准 不调外部API`（相关场景会被跳过，由你在自测后决定是否接受）"
            )

        tokens = rest.split()
        selftest_mode = None
        extra_instr = rest
        if tokens and tokens[0].lower() in ("unit_only", "auto_local", "manual_local"):
            selftest_mode = tokens[0].lower()
            if selftest_mode == "unit_only" and (blocker := unit_only_blocker(task)):
                return blocker
            extra_instr = " ".join(tokens[1:]).strip()
            self.db.update_task(tid, selftest_mode=selftest_mode)

        schema_ready = extra_instr.split(maxsplit=1)[:1] == ["测试库已就绪"]
        if schema_ready:
            extra_instr = extra_instr.removeprefix("测试库已就绪").strip()
        allow_ext_api = False
        ext_whitelist = ""
        m_ext = re.search(
            r"(?:^|\s)允许外部API\s*[=:：]\s*(\S.+?)(?=\s*$)",
            extra_instr,
            re.IGNORECASE,
        )
        if m_ext:
            ext_whitelist = m_ext.group(1).strip()
            allow_ext_api = bool(ext_whitelist)
            extra_instr = (
                extra_instr[: m_ext.start()] + extra_instr[m_ext.end() :]
            ).strip()

        def _sync_dt_ext_policy(extra: Dict[str, Any]) -> None:
            extra["test_schema_ready"] = schema_ready
            extra["allow_external_api"] = allow_ext_api
            extra["external_api_whitelist"] = ext_whitelist if allow_ext_api else ""

        self.db.mutate_extra_context(tid, _sync_dt_ext_policy)

        merged_extra, img_cnt = self._append_dingtalk_media(
            task,
            extra_instr,
            message_id=message_id,
            media_ids=media_ids,
            default_text="请参考下方附带的钉钉截图按方案编码：",
        )
        mode_now = selftest_mode or task.get("selftest_mode") or "auto_local"
        img_tip = f"，附 {img_cnt} 张图" if img_cnt else ""
        ext_tip = (
            f"，⚠️ 显式允许外部API={ext_whitelist}"
            if allow_ext_api
            else "，外部API=严禁"
        )
        self.db.add_event(
            tid,
            "PLAN_APPROVED",
            f"钉钉群控批准方案（闸门A通过，自测模式={mode_now}，测试库已确认={schema_ready}{ext_tip}{img_tip}）",
        )
        self.runner.approve_plan_and_continue(tid, extra_instructions=merged_extra)
        return (
            f"✅ #{task['zentao_id']} 方案已批准（自测模式：`{mode_now}`{img_tip}），"
            "已启动「编码 → 构建单测 → 独立审查 → 自测 → MR草稿」，到人工决策点会自动通知本群。"
        )

    def _cmd_ask_product(self, task: Dict[str, Any], *, channel_override: str = "") -> str:
        tid = int(task["id"])
        inq = self.runner.prepare_product_inquiry(tid, only_if_biz_questions=False)
        if not inq:
            return f"#{task['zentao_id']} 尚未生成方案，无法提取业务问题。"
        if not inq.get("product_user_id"):
            return (
                f"#{task['zentao_id']} 未自动匹配到产品同事钉钉账号（来源：{inq.get('product_source') or '无'}），"
                f"请直接回复 `#{task['zentao_id']} 选产品 <姓名>` 选定后再发 `问产品`。"
            )
        if not (inq.get("biz_questions") or []):
            return f"#{task['zentao_id']} 当前方案未识别到需要问产品的业务问题。"

        channel = channel_override or inq.get("channel") or "group"
        try:
            product_open_id = inq.get("product_open_id") or ""
            product_name = inq.get("product_name") or ""
            if not product_open_id or not product_name:
                uinfo = get_dingtalk_user_by_id(self.config, inq["product_user_id"])
                product_open_id = product_open_id or uinfo.get("open_id", "")
                product_name = product_name or uinfo.get("name", "")
            group_id = inq.get("group_id") or ""
            group_name = inq.get("group_name") or f"#{task['zentao_id']} {task['title'][:24]}"
            if channel == "group" and not group_id:
                me = self._get_self_info()
                members = [me.get("user_id", ""), inq["product_user_id"], inq.get("tester_user_id", "")]
                group_id = create_task_group(self.config, group_name=group_name, member_user_ids=members)
            content = adapt_draft_content_for_channel(inq.get("draft_content") or "", channel)
            send_res = send_inquiry_message(
                self.config,
                channel=channel,
                group_id=group_id,
                product_user_id=inq["product_user_id"],
                product_open_id=product_open_id,
                title=inq.get("draft_title") or f"【业务口径确认】#{task['zentao_id']}",
                content=content,
            )
        except ProductQAError as exc:
            return f"发送产品沟通失败：{exc}"

        self.db.update_inquiry(
            inq["id"],
            status="SENT_WAITING",
            channel=channel,
            product_open_id=product_open_id,
            product_name=product_name,
            group_id=group_id,
            group_name=group_name,
            draft_content=content,
            sent_msg_id=send_res.get("sent_msg_id", ""),
            sent_at=send_res.get("sent_at", ""),
            error_message="",
        )
        ch_desc = f"专项群「{group_name}」" if channel == "group" else f"钉钉私聊 {product_name}"
        self.db.add_event(tid, "PRODUCT_INQUIRY_SENT", f"钉钉群控触发向{ch_desc}发送 {len(inq['biz_questions'])} 条业务确认")
        return f"📨 已通过{ch_desc}向 **{product_name}** 发送 {len(inq['biz_questions'])} 条业务问题，后台每 5 分钟自动拉取回复并更新方案。"

    def _cmd_manual_selftest(
        self,
        task: Dict[str, Any],
        *,
        passed: bool,
        evidence: str,
        message_id: str = "",
        media_ids: Optional[List[str]] = None,
    ) -> str:
        tid = int(task["id"])
        if self.runner.is_running(tid):
            return f"#{task['zentao_id']} 正在运行中。"
        merged_ev, img_cnt = self._append_dingtalk_media(
            task,
            evidence,
            message_id=message_id,
            media_ids=media_ids,
            default_text=(
                "钉钉群内确认本地自测通过，详见下方截图："
                if passed
                else "钉钉群内打回自测，请查看下方截图并修复："
            ),
        )
        img_tip = f"（附 {img_cnt} 张图）" if img_cnt else ""
        self.runner.confirm_manual_selftest(
            tid, evidence_note=merged_ev, passed=passed, fresh_session=True
        )
        return (
            f"✅ #{task['zentao_id']} 已确认人工自测通过{img_tip}，开始起草 MR 与禅道备注。"
            if passed
            else f"🔧 #{task['zentao_id']} 已打回编码修复{img_tip}（开新会话），修完自动重跑构建与自测。"
        )

    def _cmd_review_decision(
        self,
        task: Dict[str, Any],
        decision: str,
        note: str,
        *,
        message_id: str = "",
        media_ids: Optional[List[str]] = None,
    ) -> str:
        tid = int(task["id"])
        if self.runner.is_running(tid):
            return f"#{task['zentao_id']} 正在运行中。"
        if (task.get("extra_context") or {}).get("pending_case_changes"):
            return "编码发现验收口径冲突，请先在工作台核对原预期和新预期。"
        if decision == "ignore" and (blocker := ignore_review_blocker(task)):
            return blocker
        merged_note, img_cnt = self._append_dingtalk_media(
            task,
            note,
            message_id=message_id,
            media_ids=media_ids,
            default_text=(
                "请结合下方附带的钉钉截图按审查意见修复："
                if decision == "fix"
                else "人工结合截图复核后忽略本次阻断："
            ),
        )
        img_tip = f"（附 {img_cnt} 张图）" if img_cnt else ""
        ws = self._load_ws(task)
        untested = bool(ws) and current_selftest(task, ws).get("status") == "pending"
        next_step = "开始自测，通过后起草 MR" if untested else "开始起草 MR 与禅道备注"
        self.runner.handle_review_decision(tid, decision=decision, note=merged_note, fresh_session=True)
        return (
            f"🔧 #{task['zentao_id']} 已启动全新会话按审查意见回炉修复{img_tip}。"
            if decision == "fix"
            else f"✅ #{task['zentao_id']} 已忽略审查阻断{img_tip}，{next_step}。"
        )

    def _cmd_deliver_mr(
        self,
        task: Dict[str, Any],
        *,
        dry_run_only: bool,
        write_zentao_note: bool = True,
        force_ignore_pow: bool = False,
        force_reason: str = "",
        include_all_files: bool = False,
    ) -> str:
        tid = int(task["id"])
        if self.runner.is_running(tid):
            return f"#{task['zentao_id']} 正在运行中。"
        if task["status"] not in (
            TaskStatus.WAIT_MR_APPROVAL.value,
            TaskStatus.FAILED.value,
        ):
            return f"#{task['zentao_id']} 当前状态为 {STATUS_ZH.get(task['status'], task['status'])}，不在闸门 B。"
        if not dry_run_only and not self.config.dingtalk_control.allow_group_deliver:
            return "当前配置已禁止在钉钉群内直接执行最终交付（allow_group_deliver=false），请前往网页控制台勾选文件交付。"

        ws = self._load_ws(task)
        if not ws:
            return f"#{task['zentao_id']} 缺少工作区目录，无法交付。"

        if not dry_run_only and (blocker := selftest_blocker(task, ws)):
            return blocker
        draft = ws.read_mr_draft()
        suggested = list(draft.get("suggested_files") or [])
        live_files = [
            f["path"]
            for f in collect_task_changed_files(
                task, self.config.git.ignored_untracked
            )
            if not f.get("lock_reason")
        ]

        if dry_run_only:
            self.runner.deliver_mr(tid, files=[], write_zentao_note=False, dry_run_only=True)
            return f"🔍 已启动 #{task['zentao_id']} 的 `mr-create.sh --dry-run` 预检，稍后发 `看草稿` 查看结果。"

        # 交付证明软/硬门禁校验
        pow_res = evaluate_proof_of_work(task, ws)
        if pow_res.get("has_blocking_issues") and not force_ignore_pow:
            bad_lines = "\n".join(
                f"- ❌ {it['label']}：{it['detail']}"
                for it in (pow_res.get("items") or [])
                if it.get("status") == "fail"
            )
            return (
                f"🛑 #{task['zentao_id']} 交付证明存在红灯项，未自动交付：\n{bad_lines}\n\n"
                "若确认人工复核无误，请回复：`强行交付 <放行理由>`"
            )

        # 安全选文件：默认只提 suggested_files，存在额外未预检脏文件时先拦截提醒
        extra_dirty = [f for f in live_files if suggested and f not in suggested]
        if extra_dirty and not include_all_files:
            return (
                f"⚠️ 检测到仓库中存在 {len(extra_dirty)} 个不在 MR 预检清单内的未提交文件：\n"
                + "\n".join(f"- {f}" for f in extra_dirty[:8])
                + "\n\n为防误提交，请回网页逐个勾选，或确认无误后回复：`确认交付 全部`"
            )

        chosen_files = live_files if include_all_files or not suggested else [f for f in suggested if f in live_files] or suggested
        if not chosen_files:
            return f"#{task['zentao_id']} 当前仓库无待提交文件，未执行 mr-create.sh。"

        if force_ignore_pow:
            self.db.add_event(
                tid, "POW_FORCE_OVERRIDE", f"钉钉群控强行交付（原因：{force_reason or '人工确认'}）"
            )
        self.db.add_event(
            tid,
            "MR_APPROVED",
            f"钉钉群控批准交付（闸门B通过），文件 {len(chosen_files)} 个，写禅道={write_zentao_note}",
            {"files": chosen_files},
        )
        self.runner.deliver_mr(
            tid,
            files=chosen_files,
            write_zentao_note=write_zentao_note,
            dry_run_only=False,
        )
        has_sql = build_sql_release_plan(zentao_note_text=draft.get("zentao_note") or "",
                                         sql_pending_dir=ws.dir / "sql/pending").has_sql
        return (
            f"🚀 已批准 #{task['zentao_id']} 执行 `mr-create.sh` 交付"
            f"（提交 {len(chosen_files)} 个文件，{'同步写禅道备注' if write_zentao_note else '不写禅道备注'}），"
            "完成后会自动通知本群。"
            + ("\n本单有生产 SQL，执行方式按默认规则。要自己选，合并前到「ODC 工单」页改。" if has_sql else "")
        )

    def _cmd_poll_mr(self, task: Dict[str, Any]) -> str:
        try:
            res = self.mr_poller.poll_task(int(task["id"]))
        except Exception as exc:
            return f"拉取 #{task['zentao_id']} MR 评审评论失败：{exc}"
        new_cnt = int(res.get("new_count") or 0)
        pending = (res.get("mr_watch") or {}).get("pending_comments") or []
        if not pending:
            return f"✅ #{task['zentao_id']} 拉取完成，暂无待处理 MR 评审评论。"
        preview = format_mr_comments_brief(pending)
        return (
            f"🔔 #{task['zentao_id']} 新增 {new_cnt} 条、共 {len(pending)} 条待处理评审评论：\n"
            f"{preview}\n\n"
            f"{format_next_actions_menu(TaskStatus.DELIVERED.value, task['zentao_id'])}"
        )

    def _cmd_triage_mr(
        self,
        task: Dict[str, Any],
        *,
        extra_note: str,
        message_id: str = "",
        media_ids: Optional[List[str]] = None,
    ) -> str:
        merged_extra, img_cnt = self._append_dingtalk_media(
            task,
            extra_note,
            message_id=message_id,
            media_ids=media_ids,
            default_text="请结合下方附带截图重点核实 MR 评审意见：",
        )
        try:
            res = self.mr_poller.trigger_triage(
                int(task["id"]),
                note_ids=None,
                extra_note=merged_extra,
            )
        except Exception as exc:
            return f"触发 #{task['zentao_id']} MR 评审只读核实失败：{exc}"
        img_tip = f"（附 {img_cnt} 张图）" if img_cnt else ""
        return (
            f"🔍 已启动 #{task['zentao_id']} 的 **AI 只读核实**（共 {res['triage_count']} 条 MR 评审评论{img_tip}，绝不改业务代码），"
            "核实完成后会把逐条改/不改建议发到本群。"
        )

    def _cmd_code_feedback(
        self,
        task: Dict[str, Any],
        raw_arg: str,
        *,
        message_id: str = "",
        media_ids: Optional[List[str]] = None,
    ) -> str:
        tid = int(task["id"])
        zid = task["zentao_id"]
        if self.runner.is_running(tid):
            return f"#{zid} 正在运行中，请先等待完成或发 `中止`。"
        st = str(task.get("status") or "")
        if st == TaskStatus.CANCELLED.value:
            return f"#{zid} 已取消，不支持提意见改代码。"
        if st in (
            TaskStatus.QUEUED.value,
            TaskStatus.INTAKE.value,
            TaskStatus.CLARIFYING.value,
            TaskStatus.ANALYZING.value,
            TaskStatus.WAIT_PLAN_APPROVAL.value,
        ) or (
            st == TaskStatus.FAILED.value
            and str(task.get("current_stage") or "") in ("intake", "clarify", "analyze")
            and not str(task.get("branch_name") or "").strip()
        ):
            return f"#{zid} 尚未进入编码阶段，请直接在方案阶段回复意见修订方案。"

        selftest_mode: Optional[str] = None
        fb_text = (raw_arg or "").strip()
        m_mode = re.match(r"^(unit_only|auto_local|manual_local|仅单测)(?:\s+([\s\S]*))?$", fb_text, re.IGNORECASE)
        if m_mode:
            tok = m_mode.group(1).lower()
            selftest_mode = "unit_only" if tok == "仅单测" else tok
            fb_text = (m_mode.group(2) or "").strip()

        if selftest_mode == "unit_only" and (blocker := unit_only_blocker(task)):
            return blocker
        merged_fb, img_cnt = self._append_dingtalk_media(
            task,
            fb_text,
            message_id=message_id,
            media_ids=media_ids,
            default_text="请结合下方附带的钉钉截图修改当前分支代码：",
        )
        if not merged_fb.strip():
            return f"请填写修改意见或附截图，例如：`#{zid} 改代码 unit_only 1、xxx逻辑需要调整`"

        if selftest_mode and selftest_mode != task.get("selftest_mode"):
            self.db.update_task(tid, selftest_mode=selftest_mode)
            self.db.add_event(
                tid,
                "SELFTEST_MODE_CHANGED",
                f"钉钉提意见改代码前切换自测模式：{task.get('selftest_mode')} → {selftest_mode}",
            )
        mode_tip = f"（本轮自测：{selftest_mode or task.get('selftest_mode') or 'auto_local'}）"
        img_tip = f"（附 {img_cnt} 张图）" if img_cnt else ""
        self.runner.submit_code_feedback(tid, feedback=merged_fb, fresh_session=True)
        return (
            f"✍️ #{zid} 已收到代码修改意见{img_tip}{mode_tip}，"
            "已开启全新上下文定点修改（原槽位若已释放会自动续接原分支），完成后按实际改动复测，交付前等待人工确认。"
        )

    def _cmd_fix_mr(
        self,
        task: Dict[str, Any],
        *,
        extra_note: str,
        override_escalation: bool,
        message_id: str = "",
        media_ids: Optional[List[str]] = None,
    ) -> str:
        merged_extra, img_cnt = self._append_dingtalk_media(
            task,
            extra_note,
            message_id=message_id,
            media_ids=media_ids,
            default_text="请结合下方附带的钉钉截图修复 MR 评审意见：",
        )
        try:
            res = self.mr_poller.trigger_batch_fix(
                int(task["id"]),
                note_ids=None,
                extra_note=merged_extra,
                fresh_session=True,
                override_escalation=override_escalation,
            )
        except Exception as exc:
            return f"触发 #{task['zentao_id']} MR 合并修复失败：{exc}"
        img_tip = f"（附 {img_cnt} 张图）" if img_cnt else ""
        retest = res.get("retest_ids")
        return (
            f"🔧 已打包 {res['consumed_count']} 条 MR 评审评论启动合并修复{img_tip}"
            f"（第 {res['fix_rounds']} 轮，全新上下文），修完自动跑构建/审查/自测并停在闸门 B。\n"
            + ("🧪 部分评论范围未明确，业务改动完整回归" if res.get("uncertain_notes") else
               f"🧪 建议复测 {'、'.join(retest)}，修复后按实际影响补充" if retest else "🧪 复测范围按实际改动判断，说不清时完整回归")
        )

    # ==================== 后台轮询循环 ====================

    def poll_once(self) -> Dict[str, Any]:
        """单次只读拉取专属控制群新消息并路由执行（供后台循环与手工触发共用）。"""
        dc = self.config.dingtalk_control
        if not dc.enabled or not dc.group_id:
            return {"handled": 0, "skipped": True}

        with self._state_lock:
            since_time = str(
                self._state.get("since_time")
                or datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            )
            seen = set(self._state.get("seen_msg_ids") or [])

        out = _run_dws(
            self.config,
            [
                "chat",
                "message",
                "list",
                "--group",
                dc.group_id,
                "--time",
                since_time,
                "--direction",
                "newer",
                "--limit",
                "30",
            ],
            timeout=25,
        )
        messages = (out.get("result") or {}).get("messages") or []
        messages_sorted = sorted(messages, key=lambda m: str(m.get("createTime") or ""))

        self_info = self._get_self_info()
        self_oid = self_info.get("open_id") or ""
        handled = 0
        latest_time = since_time

        for m in messages_sorted:
            if not isinstance(m, dict):
                continue
            mid = str(m.get("openMessageId") or "").strip()
            ctime = str(m.get("createTime") or "").strip()
            if not mid or mid in seen:
                if ctime and ctime > latest_time:
                    latest_time = ctime
                continue

            # 只响应群主本人发出的指令（机器人/系统消息绝不触发）
            sender_oid = str(m.get("senderOpenDingTalkId") or "").strip()
            if self_oid and sender_oid and sender_oid != self_oid:
                seen.add(mid)
                if ctime and ctime > latest_time:
                    latest_time = ctime
                continue

            # 跳过文件上传消息（避免把系统发出的 .md 文档误判为指令）
            msg_type = str(m.get("messageType") or m.get("msgType") or "").lower()
            if msg_type in ("file", "unknown"):
                seen.add(mid)
                if ctime and ctime > latest_time:
                    latest_time = ctime
                continue

            content = str(m.get("content") or "").strip()
            if content.startswith(BOT_MSG_PREFIX) or content.startswith("🤖 [mt]"):
                seen.add(mid)
                if ctime and ctime > latest_time:
                    latest_time = ctime
                continue

            media_ids = _extract_media_ids(m)
            if not content and not media_ids:
                seen.add(mid)
                if ctime and ctime > latest_time:
                    latest_time = ctime
                continue

            quoted = m.get("quotedMessage")
            quoted_text = ""
            if isinstance(quoted, dict):
                q_parts = [
                    str(quoted.get("content") or "").strip(),
                    str(quoted.get("markdownTitle") or "").strip(),
                ]
                quoted_text = "\n".join(p for p in q_parts if p)

            # 钉钉刚发出的引用消息偶发 1 秒内尚未回填 quotedMessage：若无显式单号，先延迟 1 轮（且不推进 since_time），绝不误串到别的单
            is_reply_msg = msg_type == "reply" or isinstance(quoted, dict)
            if (
                msg_type == "reply"
                and not quoted_text
                and not _extract_zentao_id_from_text(content)
                and mid not in self._deferred_reply_ids
            ):
                self._deferred_reply_ids.add(mid)
                continue
            self._deferred_reply_ids.discard(mid)
            seen.add(mid)
            if ctime and ctime > latest_time:
                latest_time = ctime

            # 先持久化 seen，防止指令执行期间重复消费
            with self._state_lock:
                self._state["seen_msg_ids"] = list(seen)
                self._state["since_time"] = latest_time
                self._save_state_unlocked(self._state)

            try:
                reply_text = self.handle_command(
                    text=content,
                    quoted_text=quoted_text,
                    message_id=mid,
                    media_ids=media_ids,
                    is_reply=is_reply_msg,
                )
            except Exception as exc:
                reply_text = f"❌ 指令执行异常：{str(exc)[:300]}"

            if reply_text:
                self._reply(reply_text, ref_msg_id=mid, ref_sender=sender_oid or self_oid)
                handled += 1

        now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        with self._state_lock:
            self._state["seen_msg_ids"] = list(seen)
            self._state["since_time"] = latest_time
            self._state["last_polled_at"] = now_str
            self._state["last_error"] = ""
            self._state["handled_count"] = int(self._state.get("handled_count") or 0) + handled
            self._save_state_unlocked(self._state)

        return {"handled": handled, "last_polled_at": now_str}

    def _loop(self) -> None:
        while not self._stop_ev.wait(max(5, int(self.config.dingtalk_control.poll_interval_sec))):
            dc = self.config.dingtalk_control
            if not dc.enabled or not dc.group_id:
                continue
            try:
                self.poll_once()
            except Exception as exc:
                with self._state_lock:
                    self._state["last_error"] = str(exc)[:300]
                    self._state["last_polled_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                    self._save_state_unlocked(self._state)
