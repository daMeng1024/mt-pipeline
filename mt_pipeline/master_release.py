"""测试完成后自动提 ODC SQL 工单与 GitLab Master MR 转正指派编排模块。

完整闭环：
1. 0 AI 额度轮询钉钉「订单组代码提交通知群」：精准捕捉测试 `@孟田` 的「提 master」通知（兼容正文或引用消息带禅道链接/单号，首次启动锚定当前时刻不回放历史）。
2. 自动定位该禅道单在受管 GitLab 仓库（支持跨前后端多仓）中本人 open 状态的 `target_branch=master` MR（兼容流水线任务与外部手工 `/mr` 任务）。
3. 冲突三级自愈：
   - 若 MR 与最新 `master` 存在冲突，借用仓库池空闲干净槽位拉取最新 `origin/master`；
   - 第一级：校验落后提交数 < 190（避开 GitLab 200 commit hook）后尝试 `git merge -X ignore-space-at-eol origin/master`；
   - 第二级：若是 <= 5 个文件的轻量移位/相邻行冲突，调用受限预算 AI 引擎解冲突，并强制通过「无冲突标记 + 零越界改文件 + 全局构建锁编译单测硬门禁」校验后推送；
   - 第三级：任何一步无把握或编译未过，立即 `merge --abort` / `reset --hard` 还原干净现场，暂停提单并在上线报告中提示人工介入。
4. 生产 SQL 提取与 ODC 提单：
   - 提取禅道最新交付备注【相关SQL】与工作区 `sql/pending/`（剔除测试脚本与回退注释）；
   - 按语法 + `ep-mysql-search` 只读查生产表行数判定 `AUTO`（立即执行）或 `TIMER`（22:00 定时），提交 ODC 工单并按 `(zentao_id, env, sql_hash)` 幂等防重；
   - 若存在生产 SQL 但 ODC 凭据未配置或提单失败，保留 Master MR 为 Draft（防止组长先合代码导致线上缺表/缺列报错）并在上线报告中提示。
5. Master MR 去 Draft + 指派组长（`trade_cloud` / `trade-web` 指派 `wupy`）并回读校验。
6. 全部 Master MR 合并后才向「个人工作消息处理」发送摘要，EP、MX 定时任务开启后单独通知。
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import ssl
import subprocess
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from mt_pipeline.acceptance_confirmation import (
    ConfirmationError, ConfirmAcceptanceRequest, current_confirmation, send_verified_note,
)
from mt_pipeline.acceptance_policy import acceptance_mode
from mt_pipeline.config import AppConfig, StageEngineConfig
from mt_pipeline.db import Database
from mt_pipeline.release_followup import ReleaseFollowups, plan_hashes
from mt_pipeline.xxl_job import FollowupError
from mt_pipeline.engines import run_engine
from mt_pipeline.gates import run_build_and_test_gate
from mt_pipeline.mr_deliver import _build_deliver_env
from mt_pipeline.mr_watch import filter_resolvable_review_comments, watch_discovery_incomplete
from mt_pipeline.multi_repo import get_task_bound_repos
from mt_pipeline.notifier import ShaniuNotifier
from mt_pipeline.odc_client import (
    OdcClient,
    OdcError,
    OdcTicketResult,
    ResolvedOdcDatabase,
)
from mt_pipeline.product_qa import _run_dws, get_self_dingtalk_info
from mt_pipeline.repo_pool import RepoPoolError, RepoPoolManager, _run_git, inspect_repo
from mt_pipeline.sql_risk import (
    ENV_EP,
    ENV_LABELS,
    ENV_MX,
    ProdQueryFn,
    RowCounterFn,
    SqlReleasePlan,
    build_sql_release_plan,
    make_ep_mysql_query_runner,
    make_ep_mysql_row_counter,
)
from mt_pipeline.workspace import TaskWorkspace
from mt_pipeline.zentao import ZentaoError, _strip_html, fetch_zentao_item


class MasterReleaseError(RuntimeError):
    pass


SYSTEM_BOT_PREFIXES: Tuple[str, ...] = (
    "✅ 代码已合并至",
    "⚠️ 上线验收预警",
    "🔔",
    "🤖",
)

MASTER_INTENT_RE = re.compile(
    r"(?:提|提到|提交|提交到|合|合并|合入|上|推|推到|去\s*draft|转正)\s*(?:到\s*)?master\b",
    re.IGNORECASE,
)

NEGATION_BEFORE_INTENT_RE = re.compile(
    r"(?:别|不要|先不|暂不|不能|不可|不用|勿|没|未|撤回|回滚|暂停|先别|缓一缓)[^，。！？,\n]{0,8}$"
)

DRAFT_TITLE_PREFIX_RE = re.compile(
    r"^(?:(?:\[Draft\]|\(Draft\)|Draft\s*:|\[WIP\]|\(WIP\)|WIP\s*:)\s*)+",
    re.IGNORECASE,
)

CONFLICT_MARKER_RE = re.compile(r"(?m)^(?:<{7}\s|={7}\s*$|>{7}\s)")


@dataclass
class ReleaseTriggerSignal:
    item_type: str  # task | bug，纯单号留空，沿用本地记录的类型
    zentao_id: str
    sender_name: str
    sender_open_id: str
    message_id: str
    create_time: str
    raw_text: str
    quoted_text: str = ""


@dataclass
class ConflictHealOutcome:
    resolved: bool
    method: str  # none | git_merge | ai_merge | failed
    detail: str
    conflict_files: List[str] = field(default_factory=list)


@dataclass
class PromotedMrRecord:
    project_path: str
    mr_iid: int
    web_url: str
    source_branch: str
    old_title: str
    new_title: str
    was_draft: bool
    assignee_username: str
    already_merged: bool = False
    conflict_heal: Optional[ConflictHealOutcome] = None


@dataclass
class MasterReleaseReport:
    zentao_id: str
    item_type: str
    title: str
    dry_run: bool
    trigger_source: str
    sql_plan: SqlReleasePlan
    odc_tickets: List[OdcTicketResult] = field(default_factory=list)
    existing_odc_flows: List[Dict[str, Any]] = field(default_factory=list)
    skipped_existing_odc: List[str] = field(default_factory=list)
    mrs: List[PromotedMrRecord] = field(default_factory=list)
    blocked_reason: str = ""
    warnings: List[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not bool(self.blocked_reason)


# ==================== 1. 钉钉提交通知群消息解析 ====================


def _extract_zentao_from_text(text: str) -> Optional[Tuple[str, str]]:
    """从文本中提取 (item_type, zentao_id)。支持禅道链接、task-18813、#18813 或 4~6 位独立单号。"""
    s = (text or "").strip()
    if not s:
        return None
    m_url = re.search(r"(task|bug)-view-(\d+)\.html", s, re.IGNORECASE)
    if m_url:
        return m_url.group(1).lower(), m_url.group(2)
    m_typed = re.search(
        r"(?<![A-Za-z0-9])(task|bug)[-_:#\s]+(\d{4,6})(?!\d)", s, re.IGNORECASE
    )
    if m_typed:
        return m_typed.group(1).lower(), m_typed.group(2)
    m_hash = re.search(r"#(\d{4,6})(?!\d)", s)
    if m_hash:
        return "", m_hash.group(1)
    # 剔除 URL 与 @数字串（钉钉引用里有时会出现 @591100991 这种 9 位账号数字）后找 4~6 位单号
    cleaned = re.sub(r"https?://\S+", " ", s)
    cleaned = re.sub(r"@\d+", " ", cleaned)
    m_plain = re.search(r"(?<![A-Za-z0-9_/-])(\d{4,6})(?![A-Za-z0-9_/-])", cleaned)
    if m_plain:
        return "", m_plain.group(1)
    return None


def _is_mentioning_self(
    msg: Dict[str, Any],
    content: str,
    *,
    self_open_id: str,
    self_names: Sequence[str],
) -> bool:
    if self_open_id:
        at_oids = msg.get("atOpenDingTalkIds") or msg.get("atOpenIds") or []
        if isinstance(at_oids, list) and self_open_id in [str(x).strip() for x in at_oids]:
            return True
        at_users = msg.get("atUsers") or []
        if isinstance(at_users, list):
            for u in at_users:
                if isinstance(u, dict):
                    uid = str(
                        u.get("openDingTalkId")
                        or u.get("dingtalkId")
                        or u.get("staffId")
                        or ""
                    ).strip()
                    if uid and uid == self_open_id:
                        return True
    for name in self_names:
        nm = (name or "").strip()
        if not nm:
            continue
        # 匹配 @孟田（后面不能紧跟其他汉字，防止同名长前缀误判）
        if re.search(rf"@{re.escape(nm)}(?![\u4e00-\u9fff])", content):
            return True
    return False


def parse_master_release_message(
    msg: Dict[str, Any],
    *,
    self_open_id: str,
    self_names: Sequence[str] = ("孟田",),
) -> Tuple[Optional[ReleaseTriggerSignal], bool]:
    """解析群单条消息，返回 (signal_or_none, defer_one_poll_for_quote)。"""
    if not isinstance(msg, dict):
        return None, False

    sender_oid = str(msg.get("senderOpenDingTalkId") or "").strip()
    if self_open_id and sender_oid and sender_oid == self_open_id:
        return None, False

    msg_type = str(msg.get("messageType") or msg.get("msgType") or "").lower()
    if msg_type in ("file", "unknown"):
        return None, False

    content = str(msg.get("content") or "").strip()
    if not content:
        return None, False
    for pref in SYSTEM_BOT_PREFIXES:
        if content.startswith(pref):
            return None, False

    if not _is_mentioning_self(
        msg, content, self_open_id=self_open_id, self_names=self_names
    ):
        return None, False

    m_intent = MASTER_INTENT_RE.search(content)
    if not m_intent:
        return None, False

    prefix_window = content[max(0, m_intent.start() - 12) : m_intent.start()]
    if NEGATION_BEFORE_INTENT_RE.search(prefix_window):
        return None, False

    quoted = msg.get("quotedMessage")
    quoted_text = ""
    if isinstance(quoted, dict):
        q_parts = [
            str(quoted.get("content") or "").strip(),
            str(quoted.get("markdownTitle") or "").strip(),
        ]
        quoted_text = "\n".join(p for p in q_parts if p)

    zt = _extract_zentao_from_text(content)
    if not zt and quoted_text:
        zt = _extract_zentao_from_text(quoted_text)

    if not zt:
        # 刚发出的引用消息偶发 1 秒内尚未回填 quotedMessage，允许外层延迟 1 轮重试
        has_quote_hint = bool(
            msg.get("quotedMessageId")
            or msg.get("replyMsgId")
            or ("quotedMessage" in msg and not quoted_text)
        )
        return None, has_quote_hint

    item_type, zentao_id = zt
    sender_name = (
        str(msg.get("senderName") or msg.get("senderNick") or "").strip()
        or sender_oid[:12]
    )
    return (
        ReleaseTriggerSignal(
            item_type=item_type,
            zentao_id=zentao_id,
            sender_name=sender_name,
            sender_open_id=sender_oid,
            message_id=str(msg.get("openMessageId") or "").strip(),
            create_time=str(msg.get("createTime") or "").strip(),
            raw_text=content,
            quoted_text=quoted_text,
        ),
        False,
    )


# ==================== 2. GitLab REST API 封装 ====================


class GitLabReleaseClient:
    def __init__(
        self,
        config: AppConfig,
        *,
        hostname: str = "gitlab.epean.cn",
        token: str = "",
        verify_ssl: bool = False,
        timeout_sec: int = 25,
    ) -> None:
        self.config = config
        self.hostname = (hostname or "gitlab.epean.cn").strip()
        self._token = (token or "").strip()
        self.timeout_sec = timeout_sec
        self._user_id_cache: Dict[str, int] = {}

        ssl_ctx = (
            ssl.create_default_context()
            if verify_ssl
            else ssl._create_unverified_context()
        )
        self._opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({}),
            urllib.request.HTTPSHandler(context=ssl_ctx),
        )

    def _get_token(self) -> str:
        if self._token:
            return self._token
        env_tok = os.environ.get("GITLAB_TOKEN", "").strip()
        if env_tok:
            self._token = env_tok
            return self._token
        proc = subprocess.run(
            ["glab", "config", "get", "token", "--host", self.hostname],
            capture_output=True,
            text=True,
            env=_build_deliver_env(self.config),
            timeout=10,
        )
        tok = (proc.stdout or "").strip()
        if proc.returncode != 0 or not tok:
            raise MasterReleaseError(
                f"无法从 `glab config get token --host {self.hostname}` 读取 GitLab PAT，请确认 glab 已登录"
            )
        self._token = tok
        return self._token

    def api(
        self,
        method: str,
        endpoint: str,
        *,
        params: Optional[Dict[str, Any]] = None,
        json_body: Optional[Dict[str, Any]] = None,
    ) -> Any:
        token = self._get_token()
        ep = endpoint.lstrip("/")
        url = f"https://{self.hostname}/api/v4/{ep}"
        if params:
            qs = urllib.parse.urlencode(
                {k: v for k, v in params.items() if v is not None}, doseq=True
            )
            if qs:
                url = f"{url}{'&' if '?' in url else '?'}{qs}"

        headers = {
            "PRIVATE-TOKEN": token,
            "Accept": "application/json",
        }
        data_bytes: Optional[bytes] = None
        if json_body is not None:
            data_bytes = json.dumps(json_body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json; charset=utf-8"

        req = urllib.request.Request(
            url, data=data_bytes, headers=headers, method=method.upper()
        )
        try:
            with self._opener.open(req, timeout=self.timeout_sec) as resp:
                raw = resp.read().decode("utf-8", errors="replace").strip()
                return json.loads(raw) if raw else None
        except urllib.error.HTTPError as exc:
            err_body = exc.read().decode("utf-8", errors="replace")[:260]
            raise MasterReleaseError(
                f"GitLab API 失败 ({method} /{ep}, HTTP {exc.code}): {err_body}"
            ) from exc
        except Exception as exc:
            raise MasterReleaseError(
                f"GitLab API 请求异常 ({method} /{ep}): {exc}"
            ) from exc

    def get_current_username(self) -> str:
        me = self.api("GET", "user") or {}
        username = str(me.get("username") or "").strip()
        if username and me.get("id") is not None:
            self._user_id_cache[username] = int(me["id"])
        return username

    def resolve_user_id(self, username: str) -> int:
        uname = (username or "").strip()
        if not uname:
            raise MasterReleaseError("GitLab 指派人 username 为空")
        if uname in self._user_id_cache:
            return self._user_id_cache[uname]
        users = self.api("GET", "users", params={"username": uname}) or []
        for u in users:
            if isinstance(u, dict) and str(u.get("username") or "") == uname:
                uid = int(u["id"])
                self._user_id_cache[uname] = uid
                return uid
        raise MasterReleaseError(f"在 GitLab ({self.hostname}) 中未找到用户: {uname}")

    def list_project_master_mrs(
        self,
        project_path: str,
        *,
        state: str = "opened",
        author_username: str = "",
    ) -> List[Dict[str, Any]]:
        enc = urllib.parse.quote(project_path, safe="")
        params: Dict[str, Any] = {
            "state": state,
            "target_branch": "master",
            "per_page": 50,
        }
        if author_username:
            params["author_username"] = author_username
        result = []
        seen_iids = set()
        while True:
            rows = self.api("GET", f"projects/{enc}/merge_requests", params=params)
            if not isinstance(rows, list):
                raise MasterReleaseError("未能读取完整的 Master MR 列表")
            if not all(isinstance(m, dict) and m.get("iid") for m in rows):
                raise MasterReleaseError("Master MR 列表记录不完整")
            page_iids = {m["iid"] for m in rows}
            if seen_iids.intersection(page_iids) or len(page_iids) != len(rows):
                raise MasterReleaseError("Master MR 分页重复，请稍后重查")
            seen_iids.update(page_iids)
            result.extend(rows)
            if len(rows) < params["per_page"] or state != "opened":
                return result
            params["page"] = params.get("page", 1) + 1

    def get_mr_fresh(
        self,
        project_path: str,
        mr_iid: int,
        *,
        wait_merge_check_sec: float = 12.0,
    ) -> Dict[str, Any]:
        """获取 MR 详情；若 GitLab 正在异步重新计算冲突状态(checking/unchecked)，短暂轮询等待。"""
        enc = urllib.parse.quote(project_path, safe="")
        deadline = time.monotonic() + max(0.0, wait_merge_check_sec)
        transient_statuses = {
            "checking",
            "unchecked",
            "preparing",
            "approvals_syncing",
        }
        mr: Dict[str, Any] = {}
        while True:
            mr = (
                self.api(
                    "GET",
                    f"projects/{enc}/merge_requests/{int(mr_iid)}",
                    params={"include_diverged_commits_count": "true"},
                )
                or {}
            )
            dms = str(mr.get("detailed_merge_status") or "").lower()
            ms = str(mr.get("merge_status") or "").lower()
            if (
                dms not in transient_statuses and ms not in transient_statuses
            ) or time.monotonic() >= deadline:
                break
            time.sleep(1.5)
        return mr

    def update_mr(
        self,
        project_path: str,
        mr_iid: int,
        *,
        title: str,
        assignee_ids: Optional[List[int]] = None,
    ) -> Dict[str, Any]:
        enc = urllib.parse.quote(project_path, safe="")
        body: Dict[str, Any] = {"title": title}
        if assignee_ids is not None:
            body["assignee_ids"] = list(assignee_ids)
        return (
            self.api(
                "PUT",
                f"projects/{enc}/merge_requests/{int(mr_iid)}",
                json_body=body,
            )
            or {}
        )


def strip_draft_prefix(title: str) -> str:
    cleaned = DRAFT_TITLE_PREFIX_RE.sub("", (title or "").strip()).strip()
    return cleaned or (title or "").strip()


def mr_matches_zentao_id(
    mr: Dict[str, Any], zentao_id: str, *, expected_branch: str = ""
) -> bool:
    src = str(mr.get("source_branch") or "").strip()
    if expected_branch and src == expected_branch:
        return True
    zid = re.escape(str(zentao_id).strip())
    branch_re = re.compile(rf"(?:^|[-_/])(?:task|bug)?[-_]?{zid}(?:$|[-_/]|[^\d])", re.IGNORECASE)
    title_re = re.compile(rf"(?:^|[^\d]){zid}(?:$|[^\d])")
    if branch_re.search(src):
        return True
    title = str(mr.get("title") or "")
    if title_re.search(title):
        return True
    return False


def mr_has_conflict(mr: Dict[str, Any]) -> bool:
    if bool(mr.get("has_conflicts")):
        return True
    dms = str(mr.get("detailed_merge_status") or "").lower()
    if dms == "conflict":
        return True
    ms = str(mr.get("merge_status") or "").lower()
    if ms == "cannot_be_merged" and dms not in ("draft_status", "not_approved", "discussions_not_resolved"):
        return True
    return False


def derive_task_release_status(
    task: Dict[str, Any],
    promoted_zentao_ids: Optional[Sequence[str]] = None,
) -> Tuple[str, str]:
    """为 DELIVERED 状态任务推导第 11 阶段(上线)的细分阶段与展示文案。

    返回 (release_phase, release_label)：
    - 非 DELIVERED -> ("", "")
    - 有未解决的开启审查评论 -> ("review_fixes", "已交付·待修N条评论")
    - Master MR 已全部 merged -> ("merged", "已上线")
    - 上线执行遇到冲突/阻断待介入 -> ("blocked", "上线待介入")
    - Master MR 已去 Draft 指派组长 -> ("promoted", "已提Master")
    - 已推 dev 等待测试测完通知 -> ("pending_test", "已交付·待测")
    """
    if str(task.get("status") or "") != "DELIVERED":
        return "", ""

    extra = task.get("extra_context") or {}
    mw = extra.get("mr_watch") or {}
    mr_rel = extra.get("master_release") or {}

    pending_comments = filter_resolvable_review_comments(mw.get("pending_comments") or [], watch=mw)
    if pending_comments:
        return "review_fixes", f"已交付·待修{len(pending_comments)}条评论"

    # 检查 Master MR 是否已全部合并
    watch_master_mrs = [
        m
        for m in (mw.get("mrs") or [])
        if isinstance(m, dict) and str(m.get("target") or "") == "master"
    ]
    rel_mrs = [m for m in (mr_rel.get("mrs") or []) if isinstance(m, dict)]
    watch_merged = bool(watch_master_mrs) and all(m.get("state") == "merged" for m in watch_master_mrs)
    merged = watch_merged or mr_rel.get("phase") == "merged" or (
        bool(rel_mrs) and all(m.get("already_merged") for m in rel_mrs)
    )
    if mw and task.get("repo_slot") and len(get_task_bound_repos(task)) > 1:
        # 在监听的旧任务可能只登记了主仓。已释放仓库的历史任务仍沿用原有上线记录。
        if watch_discovery_incomplete(task, mw) or mw.get("error_message"):
            merged = False
        elif watch_master_mrs:
            merged = watch_merged
    if merged:
        return "merged", "已上线"

    if mr_rel.get("phase") == "blocked":
        return "blocked", "上线待介入"

    zid = str(task.get("zentao_id") or "")
    promoted_set = set(str(x) for x in (promoted_zentao_ids or ()))
    if mr_rel.get("phase") == "promoted" or (zid and zid in promoted_set):
        return "promoted", "已提Master"

    return "pending_test", "已交付·待测"


# ==================== 3. 冲突自动自愈与主编排器 ====================


def _build_conflict_heal_prompt(
    *,
    zentao_id: str,
    source_branch: str,
    conflict_files: Sequence[str],
) -> str:
    files_md = "\n".join(f"- `{f}`" for f in conflict_files)
    return (
        f"你正在协助解决任务 `#{zentao_id}` 分支 `{source_branch}` 合入最新 `origin/master` 时的轻量代码冲突。\n\n"
        "### 当前处于未合并冲突状态的文件（严禁修改此列表之外的任何文件）\n"
        f"{files_md}\n\n"
        "### 硬性执行铁律\n"
        "1. 只读取并编辑上述冲突文件中的 `<<<<<<<` / `=======` / `>>>>>>>` 冲突块。\n"
        "2. 仅解决机械性/位置重叠冲突（例如：两边在同一文件相邻处各自新增了 import、枚举项、字段、方法、注解或路由）。必须同时完整保留 `HEAD`（本任务改动）与 `origin/master`（线上新合入改动）双方的有效代码。\n"
        "3. **严禁**执行 `git commit`、`git push`、`git reset`、`git merge --abort` 或修改任何非冲突文件。\n"
        "4. 如果发现双方修改了同一段核心业务逻辑且存在真实业务语义矛盾、无法 100% 确定取舍，**切勿盲猜**！请直接停止并在最终回复第一行原样输出：\n"
        "   `CONFLICT_UNRESOLVABLE: <一句话说明具体哪行存在什么业务语义冲突>`\n"
        "5. 如果冲突已安全解决，确保所有冲突标记已清除，并在回复中简述合并方式（无需运行重型构建，外层门禁会自动使用全局构建锁执行编译与单测校验）。\n"
    )


class MasterReleaseCoordinator:
    def __init__(
        self,
        config: AppConfig,
        db: Database,
        repo_pool: RepoPoolManager,
        notifier: ShaniuNotifier,
        *,
        runner: Any = None,
        gitlab_client: Optional[GitLabReleaseClient] = None,
        odc_client_factory: Optional[Callable[[], OdcClient]] = None,
        row_counter: Optional[RowCounterFn] = None,
        prod_query: Optional[ProdQueryFn] = None,
        engine_runner: Callable[..., Any] = run_engine,
        build_gate_runner: Callable[..., Any] = run_build_and_test_gate,
        zentao_fetcher: Callable[..., Dict[str, Any]] = fetch_zentao_item,
        event_bus: Any = None,
    ) -> None:
        self.config = config
        self.db = db
        self.repo_pool = repo_pool
        self.notifier = notifier
        self.runner = runner
        self.event_bus = event_bus
        self.gitlab = gitlab_client or GitLabReleaseClient(
            config,
            hostname=config.master_release.gitlab_hostname,
            verify_ssl=config.master_release.gitlab_verify_ssl,
        )
        self._odc_client_factory = odc_client_factory or self._default_odc_client
        default_q = (
            prod_query
            if prod_query is not None
            else (make_ep_mysql_query_runner() if row_counter is None else None)
        )
        self._prod_query = default_q
        self._row_counter = row_counter or make_ep_mysql_row_counter(
            query_runner=default_q
        )
        self._engine_runner = engine_runner
        self._build_gate_runner = build_gate_runner
        self._zentao_fetcher = zentao_fetcher

        self._state_path = Path(config.master_release.state_file)
        self._state_lock = threading.Lock()
        self._exec_lock = threading.Lock()
        self._state = self._load_state()
        self.followups = ReleaseFollowups(self)

    def _default_odc_client(self) -> OdcClient:
        oc = self.config.odc
        return OdcClient(
            base_url=oc.base_url,
            username=oc.username,
            password=oc.password,
            verify_ssl=oc.verify_ssl,
            timeout_sec=oc.timeout_sec,
        )

    def _load_state(self) -> Dict[str, Any]:
        if self._state_path.exists():
            try:
                data = json.loads(self._state_path.read_text(encoding="utf-8"))
                if isinstance(data, dict):
                    return data
            except Exception:
                pass
        return {
            "since_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "seen_msg_ids": [],
            "deferred_quote_counts": {},
            "submitted_odc_fingerprints": {},  # key -> {"flow_ids": [...], "urls": [...], "at": "..."}
            "promoted_mrs": {},  # "proj!iid" -> {"at": "...", "assignee": "..."}
            "release_history": [],  # 最近 100 条正式执行台账
        }

    def _save_state(self) -> None:
        self._state_path.parent.mkdir(parents=True, exist_ok=True)
        seen = list(self._state.get("seen_msg_ids") or [])
        if len(seen) > 600:
            self._state["seen_msg_ids"] = seen[-600:]
        hist = list(self._state.get("release_history") or [])
        if len(hist) > 100:
            self._state["release_history"] = hist[:100]
        tmp = self._state_path.with_suffix(".tmp")
        tmp.write_text(
            json.dumps(self._state, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        tmp.replace(self._state_path)

    # ---------- 任务上下文与 SQL 资料定位 ----------

    def _find_local_task_and_workspace(
        self, zentao_id: str, item_type: str = ""
    ) -> Tuple[Optional[Dict[str, Any]], Optional[Path]]:
        matched_task = self.db.latest_task_for_release(str(zentao_id), item_type)
        ws_dir: Optional[Path] = None
        if matched_task and matched_task.get("workspace_dir"):
            cand = Path(str(matched_task["workspace_dir"])).expanduser()
            if cand.is_dir():
                ws_dir = cand
        if ws_dir is None:
            ws_root = TaskWorkspace.item_root(
                self.config.paths.agent_workspace_root,
                (matched_task or {}).get("item_type") or item_type,
            )
            ws_dir = min((p for p in ws_root.glob(f"{zentao_id}-*") if p.is_dir()), default=None)
        return matched_task, ws_dir

    def _collect_zentao_delivery_note(
        self,
        *,
        item_type: str,
        zentao_id: str,
        ws_dir: Optional[Path],
        author_names: Sequence[str],
    ) -> Tuple[str, str]:
        """返回 (title, delivery_note_text)。优先从禅道线上最新本人交付备注读取，本地 docs/zentao-note.txt 兜底。"""
        title = ""
        online_note = ""
        try:
            data = self._zentao_fetcher(
                self.config, item_type=item_type, zentao_id=zentao_id
            )
            inner = data.get(item_type) if isinstance(data.get(item_type), dict) else data
            if isinstance(inner, dict):
                title = str(inner.get("name") or inner.get("title") or "").strip()
            actions = data.get("actions") or (
                inner.get("actions") if isinstance(inner, dict) else None
            )
            if isinstance(actions, dict):
                actions = list(actions.values())
            if isinstance(actions, list):
                author_low = {a.strip().lower() for a in author_names if a and a.strip()}
                for act in reversed(actions):
                    if not isinstance(act, dict):
                        continue
                    comment = _strip_html(str(act.get("comment") or "")).strip()
                    if not comment or "【测试环境验收】" in comment:
                        continue
                    actor = str(act.get("actor") or "").strip().lower()
                    has_delivery_markers = any(
                        mk in comment
                        for mk in ("【相关SQL】", "【需人工处理】", "【实现内容】", "【影响点】")
                    )
                    if has_delivery_markers and (not author_low or not actor or actor in author_low):
                        online_note = comment
                        break
        except Exception:
            pass

        local_note = ""
        if ws_dir and (ws_dir / "docs" / "zentao-note.txt").is_file():
            local_note = (ws_dir / "docs" / "zentao-note.txt").read_text(
                encoding="utf-8", errors="replace"
            )

        chosen_note = online_note if online_note.strip() else local_note
        return title, chosen_note

    # ---------- GitLab Master MR 搜索 ----------

    def _discover_target_master_mrs(
        self,
        zentao_id: str,
        *,
        local_task: Optional[Dict[str, Any]],
        author_username: str,
        opened_only: bool = False,
    ) -> Tuple[List[Tuple[str, Dict[str, Any]]], List[Tuple[str, Dict[str, Any]]]]:
        """返回 (opened_mrs, already_merged_mrs)，每项为 (project_path, mr_dict)。"""
        mr_cfg = self.config.master_release
        project_paths = list(mr_cfg.gitlab_projects)
        expected_branch = str((local_task or {}).get("branch_name") or "").strip()

        # 若本地任务已知项目，排在首位但仍扫描全部受管项目（支持同一单号前后端双仓联提）
        local_proj_key = str((local_task or {}).get("project") or "").strip()
        key_to_gl_proj = mr_cfg.project_key_to_gitlab
        if local_proj_key and local_proj_key in key_to_gl_proj:
            pref = key_to_gl_proj[local_proj_key]
            project_paths = [pref] + [p for p in project_paths if p != pref]

        opened: List[Tuple[str, Dict[str, Any]]] = []
        merged: List[Tuple[str, Dict[str, Any]]] = []
        for proj in project_paths:
            open_list = self.gitlab.list_project_master_mrs(
                proj, state="opened", author_username=author_username
            )
            for m in open_list:
                if mr_matches_zentao_id(
                    m, zentao_id, expected_branch=expected_branch
                ):
                    opened.append((proj, m))

        if not opened and not opened_only:
            for proj in project_paths:
                merged_list = self.gitlab.list_project_master_mrs(
                    proj, state="merged", author_username=author_username
                )
                for m in merged_list:
                    if mr_matches_zentao_id(
                        m, zentao_id, expected_branch=expected_branch
                    ):
                        merged.append((proj, m))
        return opened, merged

    # ---------- 冲突三级自愈 ----------

    def _resolve_project_key_from_gitlab_path(self, gitlab_project: str) -> str:
        for k, v in self.config.master_release.project_key_to_gitlab.items():
            if v == gitlab_project:
                return k
        return gitlab_project.split("/")[-1]

    def _attempt_conflict_heal(
        self,
        *,
        zentao_id: str,
        item_type: str,
        gitlab_project: str,
        mr: Dict[str, Any],
        local_task: Optional[Dict[str, Any]],
    ) -> ConflictHealOutcome:
        mr_cfg = self.config.master_release
        if not mr_cfg.auto_resolve_conflicts:
            return ConflictHealOutcome(
                resolved=False,
                method="failed",
                detail="已关闭冲突自动自愈配置 (master_release.auto_resolve_conflicts=false)",
            )

        source_branch = str(mr.get("source_branch") or "").strip()
        mr_iid = int(mr["iid"])
        if not source_branch:
            return ConflictHealOutcome(
                resolved=False, method="failed", detail="MR source_branch 为空"
            )

        project_key = self._resolve_project_key_from_gitlab_path(gitlab_project)
        task_id = int(local_task["id"]) if local_task and local_task.get("id") else 0
        if task_id and self.runner and hasattr(self.runner, "is_running"):
            if self.runner.is_running(task_id):
                return ConflictHealOutcome(
                    resolved=False,
                    method="failed",
                    detail=f"任务 #{zentao_id} 正在运行流水线步骤，拒绝并发改动仓库",
                )

        # 挑选安全干净的仓库槽位（绝不创建 git worktree）
        borrowed_slot_name: Optional[str] = None
        borrowed_via_db = False
        heal_lock_file: Optional[Path] = None
        repo_path: Optional[Path] = None
        orig_branch = ""
        ignored = self.config.git.ignored_untracked

        slots = self.repo_pool.list_slots_with_live_status()
        if task_id and local_task and local_task.get("repo_slot"):
            own_slot = next(
                (
                    s
                    for s in slots
                    if s["name"] == local_task["repo_slot"]
                    and s["lock_task_id"] == task_id
                    and s["exists"]
                    and s["is_clean"]
                ),
                None,
            )
            if own_slot:
                repo_path = Path(own_slot["path"])
                orig_branch = str(own_slot.get("branch") or "")

        if repo_path is None:
            free_clean = [
                s
                for s in slots
                if s["project"] == project_key
                and s["exists"]
                and s["lock_task_id"] is None
                and s["is_clean"]
                and not (Path(s["path"]) / ".git" / "mt_conflict_heal.lock").exists()
            ]
            for cand in free_clean:
                if task_id > 0:
                    if not self.db.lock_repo_slot(cand["name"], task_id):
                        continue
                    borrowed_via_db = True
                else:
                    lf = Path(cand["path"]) / ".git" / "mt_conflict_heal.lock"
                    try:
                        lf.write_text(str(os.getpid()), encoding="utf-8")
                        heal_lock_file = lf
                    except OSError:
                        continue
                borrowed_slot_name = cand["name"]
                repo_path = Path(cand["path"])
                orig_branch = str(cand.get("branch") or "")
                break

        if repo_path is None:
            return ConflictHealOutcome(
                resolved=False,
                method="failed",
                detail=f"项目 {project_key} 当前无空闲干净仓库槽位，为保护本地未提交改动未自动合入",
            )

        env = _build_deliver_env(self.config)

        def _git(args: List[str], timeout: int = 90) -> Tuple[int, str, str]:
            proc = subprocess.run(
                ["git", "-C", str(repo_path), *args],
                capture_output=True,
                text=True,
                env=env,
                timeout=timeout,
            )
            return proc.returncode, proc.stdout or "", proc.stderr or ""

        try:
            rc_f, out_f, err_f = _git(
                ["fetch", "origin", "master", source_branch], timeout=120
            )
            if rc_f != 0:
                return ConflictHealOutcome(
                    resolved=False,
                    method="failed",
                    detail=f"git fetch origin master 失败: {(err_f or out_f).strip()[:200]}",
                )

            # 检查本地若已有同名分支是否存在未推送提交，防止丢失本地代码
            rc_loc, _, _ = _git(
                ["show-ref", "--verify", f"refs/heads/{source_branch}"]
            )
            if rc_loc == 0:
                rc_ahead, out_ahead, _ = _git(
                    ["rev-list", "--count", f"origin/{source_branch}..{source_branch}"]
                )
                if rc_ahead == 0 and int((out_ahead or "0").strip() or "0") > 0:
                    return ConflictHealOutcome(
                        resolved=False,
                        method="failed",
                        detail=f"本地槽位分支 {source_branch} 存在未推送提交，拒绝自动覆盖",
                    )
                rc_co, out_co, err_co = _git(["checkout", source_branch])
                if rc_co != 0:
                    return ConflictHealOutcome(
                        resolved=False,
                        method="failed",
                        detail=f"切分支失败: {(err_co or out_co).strip()[:180]}",
                    )
                _git(["reset", "--hard", f"origin/{source_branch}"])
            else:
                rc_co, out_co, err_co = _git(
                    ["checkout", "-B", source_branch, f"origin/{source_branch}"]
                )
                if rc_co != 0:
                    return ConflictHealOutcome(
                        resolved=False,
                        method="failed",
                        detail=f"检出远端分支失败: {(err_co or out_co).strip()[:180]}",
                    )

            # 200 commit push hook 硬红线检查
            rc_cnt, out_cnt, _ = _git(
                ["rev-list", "--count", "HEAD..origin/master"]
            )
            behind_cnt = int((out_cnt or "0").strip() or "0") if rc_cnt == 0 else 0
            if behind_cnt >= mr_cfg.max_merge_commits:
                return ConflictHealOutcome(
                    resolved=False,
                    method="failed",
                    detail=(
                        f"分支落后 origin/master 达 {behind_cnt} 个提交（接近/超过 GitLab 200 commit push hook 限制），"
                        "不能直接 merge master，请基于最新 master rebase 或新建分支迁移 patch"
                    ),
                )

            # 第一波：尝试 Git 自动合并（忽略行尾空白差异）
            rc_m, out_m, err_m = _git(
                [
                    "merge",
                    "--no-commit",
                    "--no-ff",
                    "-X",
                    "ignore-space-at-eol",
                    "origin/master",
                ]
            )
            if rc_m == 0:
                # 可能本身在最新引用下已无实质冲突或已自动合入
                rc_st, out_st, _ = _git(["status", "--porcelain"])
                has_merge_head = (repo_path / ".git" / "MERGE_HEAD").exists()
                if has_merge_head:
                    rc_cm, out_cm, err_cm = _git(
                        [
                            "commit",
                            "-m",
                            f"chore(#{zentao_id}): merge origin/master into {source_branch}",
                        ]
                    )
                    if rc_cm != 0:
                        _git(["merge", "--abort"])
                        return ConflictHealOutcome(
                            resolved=False,
                            method="failed",
                            detail=f"自动合并 commit 失败: {(err_cm or out_cm).strip()[:180]}",
                        )
                    rc_ps, out_ps, err_ps = _git(
                        ["push", "origin", f"HEAD:{source_branch}"], timeout=120
                    )
                    if rc_ps != 0:
                        _git(["reset", "--hard", f"origin/{source_branch}"])
                        return ConflictHealOutcome(
                            resolved=False,
                            method="failed",
                            detail=f"自动合并后 git push 失败: {(err_ps or out_ps).strip()[:200]}",
                        )
                refreshed = self.gitlab.get_mr_fresh(
                    gitlab_project, mr_iid, wait_merge_check_sec=15.0
                )
                if not mr_has_conflict(refreshed):
                    return ConflictHealOutcome(
                        resolved=True,
                        method="git_merge",
                        detail=f"已自动将最新 origin/master（+{behind_cnt} commits）干净合入并推送",
                    )

            # 获取未合并冲突文件列表
            _, out_u, _ = _git(
                ["-c", "core.quotepath=false", "diff", "--name-only", "--diff-filter=U"]
            )
            conflict_files = [
                ln.strip() for ln in out_u.splitlines() if ln.strip()
            ]
            if not conflict_files:
                _git(["merge", "--abort"])
                _git(["reset", "--hard", f"origin/{source_branch}"])
                return ConflictHealOutcome(
                    resolved=False,
                    method="failed",
                    detail=f"git merge 返回非零但未定位到文本冲突文件: {(err_m or out_m).strip()[:180]}",
                )

            if (
                not mr_cfg.ai_conflict_heal_enabled
                or len(conflict_files) > mr_cfg.max_ai_conflict_files
            ):
                _git(["merge", "--abort"])
                _git(["reset", "--hard", f"origin/{source_branch}"])
                return ConflictHealOutcome(
                    resolved=False,
                    method="failed",
                    detail=(
                        f"存在 {len(conflict_files)} 个冲突文件（上限 {mr_cfg.max_ai_conflict_files} 或已关闭 AI 解冲突）"
                    ),
                    conflict_files=conflict_files,
                )

            # 检查是否含删除/重命名/二进制冲突（porcelain 非 UU）
            _, out_porc, _ = _git(
                ["-c", "core.quotepath=false", "status", "--porcelain"]
            )
            non_uu = []
            pre_staged_Set = set()
            for ln in out_porc.splitlines():
                if len(ln) < 4:
                    continue
                xy = ln[:2]
                path_part = ln[3:].strip().strip('"')
                if "U" in xy or xy in ("AA", "DD"):
                    if xy not in ("UU", "AA"):
                        non_uu.append(f"{xy} {path_part}")
                elif xy.strip() and xy != "??":
                    pre_staged_Set.add(path_part)

            if non_uu:
                _git(["merge", "--abort"])
                _git(["reset", "--hard", f"origin/{source_branch}"])
                return ConflictHealOutcome(
                    resolved=False,
                    method="failed",
                    detail=f"包含删除/类型变更冲突 ({', '.join(non_uu[:4])})，需人工裁决",
                    conflict_files=conflict_files,
                )

            # 第二波：调用受限预算 AI 引擎解决轻量位置冲突 + 构建单测硬门禁验证
            ws = TaskWorkspace.ensure(
                Path(self.config.paths.agent_workspace_root).expanduser(),
                zentao_id=zentao_id,
                item_type=item_type,
                existing_dir=(local_task or {}).get("workspace_dir"),
                title=str(mr.get("title") or zentao_id),
                project=project_key,
                branch=source_branch,
            )
            log_dir = Path(self.config.paths.log_dir)
            log_dir.mkdir(parents=True, exist_ok=True)
            ts_tag = datetime.now().strftime("%Y%m%d-%H%M%S")
            ai_log = log_dir / f"master-conflict-heal-{zentao_id}-{ts_tag}.log"
            prompt = _build_conflict_heal_prompt(
                zentao_id=zentao_id,
                source_branch=source_branch,
                conflict_files=conflict_files,
            )
            fake_task = local_task or {
                "id": 0,
                "zentao_id": zentao_id,
                "project": project_key,
                "title": str(mr.get("title") or ""),
                "test_command": "",
            }
            eng_res = self._engine_runner(
                mr_cfg.conflict_heal_engine,
                stage="conflict_heal",
                prompt=prompt,
                cwd=repo_path,
                log_file=ai_log,
                task=fake_task,
                workspace=ws,
            )
            out_txt = str(getattr(eng_res, "output_text", "") or "")
            if getattr(eng_res, "exit_code", 1) != 0 or "CONFLICT_UNRESOLVABLE" in out_txt:
                _git(["merge", "--abort"])
                _git(["reset", "--hard", f"origin/{source_branch}"])
                reason_line = next(
                    (
                        ln.strip()
                        for ln in out_txt.splitlines()
                        if "CONFLICT_UNRESOLVABLE" in ln
                    ),
                    f"AI 判定无法安全消解冲突 (exit={getattr(eng_res, 'exit_code', 1)})",
                )
                return ConflictHealOutcome(
                    resolved=False,
                    method="failed",
                    detail=reason_line[:220],
                    conflict_files=conflict_files,
                )

            # 校验 1：冲突标记必须 100% 清零
            for rel_cf in conflict_files:
                fp = repo_path / rel_cf
                if not fp.is_file():
                    _git(["merge", "--abort"])
                    _git(["reset", "--hard", f"origin/{source_branch}"])
                    return ConflictHealOutcome(
                        resolved=False,
                        method="failed",
                        detail=f"冲突文件 {rel_cf} 被意外移除，已回滚",
                        conflict_files=conflict_files,
                    )
                txt_cf = fp.read_text(encoding="utf-8", errors="replace")
                if CONFLICT_MARKER_RE.search(txt_cf):
                    _git(["merge", "--abort"])
                    _git(["reset", "--hard", f"origin/{source_branch}"])
                    return ConflictHealOutcome(
                        resolved=False,
                        method="failed",
                        detail=f"文件 {rel_cf} 仍残留冲突标记，已回滚",
                        conflict_files=conflict_files,
                    )

            # 校验 2：严禁越界修改非冲突文件
            _, after_porc, _ = _git(
                ["-c", "core.quotepath=false", "status", "--porcelain", "-uall"]
            )
            allowed_set = set(conflict_files) | pre_staged_Set
            unexpected: List[str] = []
            for ln in after_porc.splitlines():
                if len(ln) < 4:
                    continue
                xy = ln[:2]
                rel_p = ln[3:].strip().strip('"')
                if " -> " in rel_p:
                    rel_p = rel_p.split(" -> ", 1)[1].strip().strip('"')
                if xy == "??":
                    live_chk = inspect_repo(repo_path, ignored)
                    if any(d.endswith(rel_p) for d in live_chk["dirty_files"]):
                        unexpected.append(rel_p)
                elif rel_p not in allowed_set:
                    unexpected.append(rel_p)
            if unexpected:
                _git(["merge", "--abort"])
                _git(["reset", "--hard", f"origin/{source_branch}"])
                return ConflictHealOutcome(
                    resolved=False,
                    method="failed",
                    detail=f"检测到越界改动非冲突文件 ({', '.join(unexpected[:4])})，已安全回滚",
                    conflict_files=conflict_files,
                )

            # 暂存冲突文件后执行构建与单测硬门禁
            rc_add, out_add, err_add = _git(["add", "--", *conflict_files])
            if rc_add != 0:
                _git(["merge", "--abort"])
                _git(["reset", "--hard", f"origin/{source_branch}"])
                return ConflictHealOutcome(
                    resolved=False,
                    method="failed",
                    detail=f"git add 冲突文件失败: {(err_add or out_add).strip()[:160]}",
                    conflict_files=conflict_files,
                )

            gate_log = log_dir / f"master-conflict-gate-{zentao_id}-{ts_tag}.log"
            gate_res = self._build_gate_runner(
                self.config,
                task=fake_task,
                repo_path=repo_path,
                log_file=gate_log,
            )
            if not getattr(gate_res, "passed", False):
                _git(["merge", "--abort"])
                _git(["reset", "--hard", f"origin/{source_branch}"])
                return ConflictHealOutcome(
                    resolved=False,
                    method="failed",
                    detail=f"解冲突后编译/单测门禁未通过 ({getattr(gate_res, 'summary', '')[:160]})，已安全回滚",
                    conflict_files=conflict_files,
                )

            rc_cm, out_cm, err_cm = _git(
                [
                    "commit",
                    "-m",
                    f"chore(#{zentao_id}): merge origin/master and resolve conflicts",
                ]
            )
            if rc_cm != 0:
                _git(["merge", "--abort"])
                _git(["reset", "--hard", f"origin/{source_branch}"])
                return ConflictHealOutcome(
                    resolved=False,
                    method="failed",
                    detail=f"解冲突 commit 失败: {(err_cm or out_cm).strip()[:160]}",
                    conflict_files=conflict_files,
                )

            rc_ps, out_ps, err_ps = _git(
                ["push", "origin", f"HEAD:{source_branch}"], timeout=120
            )
            if rc_ps != 0:
                _git(["reset", "--hard", f"origin/{source_branch}"])
                return ConflictHealOutcome(
                    resolved=False,
                    method="failed",
                    detail=f"解冲突后 git push 失败: {(err_ps or out_ps).strip()[:200]}",
                    conflict_files=conflict_files,
                )

            refreshed = self.gitlab.get_mr_fresh(
                gitlab_project, mr_iid, wait_merge_check_sec=15.0
            )
            if mr_has_conflict(refreshed):
                return ConflictHealOutcome(
                    resolved=False,
                    method="failed",
                    detail="推送后 GitLab 仍报告存在合并冲突",
                    conflict_files=conflict_files,
                )

            return ConflictHealOutcome(
                resolved=True,
                method="ai_merge",
                detail=f"已自动合入最新 master 并消解 {len(conflict_files)} 个文件冲突（已通过编译单测门禁）",
                conflict_files=conflict_files,
            )
        except Exception as exc:
            _git(["merge", "--abort"])
            _git(["reset", "--hard", f"origin/{source_branch}"])
            return ConflictHealOutcome(
                resolved=False,
                method="failed",
                detail=f"冲突处理异常: {exc}",
            )
        finally:
            if borrowed_slot_name:
                try:
                    if orig_branch and orig_branch != "HEAD":
                        _git(["checkout", orig_branch])
                except Exception:
                    pass
                if heal_lock_file is not None:
                    heal_lock_file.unlink(missing_ok=True)
                if borrowed_via_db and task_id > 0:
                    self.db.release_repo_slot(borrowed_slot_name, task_id=task_id)

    # ---------- ODC 工单幂等指纹 ----------

    @staticmethod
    def _sql_odc_fingerprint(zentao_id: str, env_key: str, sql_text: str) -> str:
        digest = hashlib.sha256(sql_text.strip().encode("utf-8")).hexdigest()[:16]
        return f"{zentao_id}:{env_key}:{digest}"

    # ---------- 主执行入口 ----------

    def execute_release(
        self,
        *,
        zentao_id: str,
        item_type: str = "",
        trigger_source: str = "手动指令",
        trigger_message: str = "",
        origin: Optional[Dict[str, str]] = None,
        dry_run: bool = False,
        strategy_override: str = "",  # "" | "AUTO" | "TIMER"
        acceptance: Optional[Tuple[int, ConfirmAcceptanceRequest]] = None,
    ) -> MasterReleaseReport:
        """执行完整的『冲突自愈 -> SQL 分级与 ODC 提单 -> Master MR 去 Draft 指派组长 -> 上线核验』流程。"""
        with self._exec_lock:
            if hasattr(self._prod_query, "clear_cache"):
                self._prod_query.clear_cache()
            t0 = time.monotonic()
            report = self._execute_release_locked(
                zentao_id=str(zentao_id).strip(),
                item_type=(item_type or "").strip().lower(),
                trigger_source=trigger_source,
                trigger_message=trigger_message,
                dry_run=dry_run,
                strategy_override=strategy_override.strip().upper(),
                acceptance=acceptance,
            )
            duration_ms = int((time.monotonic() - t0) * 1000)
            self._sync_local_task_release_stage(
                report, dry_run=dry_run, duration_ms=duration_ms
            )
            if not dry_run:
                entry = self._record_release_history(report)
                if report.ok and self.config.master_release.enabled:
                    task, _ = self._find_local_task_and_workspace(report.zentao_id, report.item_type)
                    if not task:
                        self.followups.track_external(entry, report.sql_plan, origin)
                    elif task.get("status") == "DELIVERED":
                        try:
                            view = self.followups.run(task["id"], "release", origin=origin, plan=report.sql_plan)
                            report.warnings.extend(view["summary"])
                            if view["configured"]:
                                report.sql_plan.non_sql_todos = self.db.get_task(task["id"])["extra_context"]["master_release"]["non_sql_todos"]
                        except Exception as exc:
                            report.warnings.append(str(exc) if isinstance(exc, FollowupError) else "上线后核验异常，请在上线页重查")
            return report

    def _sync_local_task_release_stage(
        self,
        report: MasterReleaseReport,
        *,
        dry_run: bool,
        duration_ms: int = 0,
    ) -> None:
        """将第 11 阶段（11.上线）预检/执行产物、extra_context 与 step_runs 轨迹同步写回本地任务。"""
        local_task, ws_dir = self._find_local_task_and_workspace(report.zentao_id, report.item_type)
        if dry_run and (local_task or {}).get("extra_context", {}).get("master_release", {}).get("phase") in ("promoted", "merged"):
            return  # 预检结果仍返回请求端，不能覆盖正式工单、原消息或定时任务记录
        md = format_master_release_markdown(report)
        if ws_dir:
            try:
                from mt_pipeline.workspace import stamp_markdown_updated_at

                docs_dir = ws_dir / "docs"
                docs_dir.mkdir(parents=True, exist_ok=True)
                (docs_dir / "master-release.md").write_text(
                    stamp_markdown_updated_at(md), encoding="utf-8"
                )
            except Exception:
                pass

        if not local_task or not local_task.get("id"):
            return

        tid = int(local_task["id"])
        fresh_task = self.db.get_task(tid) or local_task
        extra = dict(fresh_task.get("extra_context") or {})
        prev_rel = dict(extra.get("master_release") or {})
        prev_phase = str(prev_rel.get("phase") or "")

        all_merged = bool(report.mrs) and all(m.already_merged for m in report.mrs)
        if all_merged and not report.sql_plan.has_pending_sql and report.ok:
            new_phase = "merged"
        elif not dry_run:
            new_phase = "promoted" if report.ok else "blocked"
        else:
            # 只读预检不降级已完成的 promoted/merged 状态
            new_phase = (
                prev_phase
                if prev_phase in ("promoted", "merged")
                else ("previewed" if report.ok else "preview_blocked")
            )

        extra["master_release"] = {
            "phase": new_phase,
            "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "dry_run": dry_run,
            "ok": report.ok,
            "trigger_source": report.trigger_source,
            "blocked_reason": report.blocked_reason,
            "execution_strategy": report.sql_plan.execution_strategy,
            "scheduled_time_str": report.sql_plan.scheduled_time_str,
            "sql_hashes": plan_hashes(self, report.zentao_id, report.sql_plan),
            "high_risk": any(it.risk_level == "HIGH" for it in report.sql_plan.items if it.pending_envs),
            "sql_count": len(report.sql_plan.items),
            "pending_sql_count": sum(
                1 for it in report.sql_plan.items if not it.is_fully_executed
            ),
            "non_sql_todos": list(report.sql_plan.non_sql_todos),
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
            "existing_odc_flows": list(report.existing_odc_flows),
        }

        update_kwargs: Dict[str, Any] = {"extra_context": extra}
        if (
            not dry_run
            and str(fresh_task.get("status") or "") == "DELIVERED"
            and report.ok
        ):
            update_kwargs["current_stage"] = "release"
        self.db.update_task(tid, **update_kwargs)

        if not dry_run and new_phase == "merged" and fresh_task.get("repo_slot"):
            is_busy = bool(self.runner and self.runner.is_running(tid))
            self.repo_pool.auto_release_completed_task_slot(
                tid,
                is_task_running=is_busy,
                reason="11.上线核验确认 Master MR 已全部合并，自动释放仓库槽位",
            )

        if not dry_run:
            run_id = self.db.create_step_run(
                task_id=tid,
                stage="release",
                engine="master_release",
            )
            log_dir = Path(self.config.paths.log_dir)
            log_dir.mkdir(parents=True, exist_ok=True)
            log_file = log_dir / f"task-{tid}-release-{run_id}.log"
            log_file.write_text(md + "\n", encoding="utf-8")
            self.db.update_step_run(run_id, log_path=str(log_file))
            summary_txt = (
                f"Master 上线完成（SQL策略: {report.sql_plan.execution_strategy}，MR数: {len(report.mrs)}）"
                if report.ok
                else f"需介入：{report.blocked_reason[:160]}"
            )
            self.db.finish_step_run(
                run_id,
                status="SUCCESS" if report.ok else "FAILED",
                exit_code=0 if report.ok else 1,
                duration_ms=duration_ms,
                summary=summary_txt,
                command=f"master_release #{report.zentao_id} ({report.trigger_source})",
            )

        if self.event_bus and hasattr(self.event_bus, "publish"):
            try:
                self.event_bus.publish(
                    tid,
                    "state",
                    {
                        "task_id": tid,
                        "status": fresh_task.get("status"),
                        "current_stage": "release",
                    },
                )
            except Exception:
                pass

    def _record_release_history(self, report: MasterReleaseReport) -> Dict[str, Any]:
        base_zt = (
            (self.config.paths.zentao_base_url or "").strip().rstrip("/")
            or os.environ.get("ZENTAO_URL", "").strip().rstrip("/")
        )
        zt_url = (
            f"{base_zt}/{report.item_type}-view-{report.zentao_id}.html"
            if base_zt
            else ""
        )
        entry = {
            "at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "zentao_id": report.zentao_id,
            "item_type": report.item_type,
            "zentao_url": zt_url,
            "title": report.title,
            "ok": report.ok,
            "trigger_source": report.trigger_source,
            "blocked_reason": report.blocked_reason,
            "execution_strategy": report.sql_plan.execution_strategy,
            "scheduled_time_str": report.sql_plan.scheduled_time_str,
            "sql_count": len(report.sql_plan.items),
            "non_sql_todos": list(report.sql_plan.non_sql_todos),
            "mrs": [
                {
                    "project_path": m.project_path,
                    "mr_iid": m.mr_iid,
                    "web_url": m.web_url,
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
        }
        with self._state_lock:
            hist = list(self._state.get("release_history") or [])
            hist.insert(0, entry)
            self._state["release_history"] = hist[:100]
            self._save_state()
        return entry

    def get_overview_state(self) -> Dict[str, Any]:
        """返回供前端『Master 上线』看板渲染的历史台账与已转正单号集合（0 AI 额度）。"""
        with self._state_lock:
            hist = list(self._state.get("release_history") or [])
            promoted = dict(self._state.get("promoted_mrs") or {})
            followups = list(self._state.get("release_followups", {}).values())
        for follow in followups:
            for i, row in enumerate(hist):
                if (row.get("ok") and row.get("zentao_id") == follow["zid"]
                        and row.get("item_type") == follow["kind"]
                        and row.get("trigger_source") == follow["source"]):
                    hist[i] = dict(row, non_sql_todos=follow["todos"], mrs=follow["mrs"],
                                   pending_sql_count=follow["pending"],
                                   job_name=follow["spec"].get("name") if follow["configured"] else "")
                    break
        promoted_zids = sorted(
            {
                str(v.get("zentao_id") or "")
                for v in promoted.values()
                if isinstance(v, dict) and v.get("zentao_id")
            }
        )
        return {
            "history": hist,
            "promoted_mrs": promoted,
            "promoted_zentao_ids": promoted_zids,
        }

    def check_odc_connectivity(self) -> Dict[str, Any]:
        """只读校验 ODC 登录连通性与亿品/梦旋目标生产库匹配结果（绝不创建工单、不回显密码）。"""
        oc = self.config.odc
        res: Dict[str, Any] = {
            "enabled": oc.enabled,
            "base_url": oc.base_url,
            "ticket_mode": oc.ticket_mode,
            "configured": bool(oc.username and oc.password),
            "ok": False,
            "account_name": "",
            "organization_id": None,
            "targets": [],
            "error": "",
        }
        if not res["configured"]:
            res["error"] = "尚未在 config.yaml 填写 odc.username / odc.password"
            return res
        try:
            client = self._odc_client_factory()
            me = client.login()
            res["account_name"] = str(
                me.get("accountName") or me.get("name") or oc.username
            )
            res["organization_id"] = getattr(client, "_organization_id", None)
            dbs = client.list_databases()
            all_ok = True
            for env_k in (ENV_EP, ENV_MX):
                t_cfg = oc.targets.get(env_k)
                if not t_cfg or not t_cfg.enabled:
                    continue
                try:
                    resolved = client.resolve_database(
                        env_k,
                        explicit_database_id=t_cfg.database_id,
                        explicit_project_id=t_cfg.project_id,
                        schema_name=t_cfg.schema_name,
                        keywords=t_cfg.keywords,
                        cached_databases=dbs,
                    )
                    res["targets"].append(
                        {
                            "env_key": env_k,
                            "env_label": ENV_LABELS.get(env_k, env_k),
                            "ok": True,
                            "database_id": resolved.database_id,
                            "database_name": resolved.database_name,
                            "datasource_name": resolved.datasource_name,
                            "project_name": resolved.project_name,
                            "project_id": resolved.project_id,
                        }
                    )
                except Exception as exc_t:
                    all_ok = False
                    res["targets"].append(
                        {
                            "env_key": env_k,
                            "env_label": ENV_LABELS.get(env_k, env_k),
                            "ok": False,
                            "error": str(exc_t),
                        }
                    )
            res["ok"] = all_ok
        except Exception as exc:
            res["error"] = str(exc)
        return res

    def _execute_release_locked(
        self,
        *,
        zentao_id: str,
        item_type: str,
        trigger_source: str,
        trigger_message: str,
        dry_run: bool,
        strategy_override: str,
        acceptance: Optional[Tuple[int, ConfirmAcceptanceRequest]] = None,
    ) -> MasterReleaseReport:
        local_task, ws_dir = self._find_local_task_and_workspace(zentao_id, item_type)
        item_type = item_type or (local_task or {}).get("item_type") or "task"

        # 备注与正式上线共用执行锁。所有入口在产生外部副作用之前重新查表。
        required = bool(local_task and derive_task_release_status(local_task)[0] != "merged"
                        and acceptance_mode(self.config, zentao_id) == "required")
        if acceptance:
            tid, request = acceptance
            if dry_run or not required or local_task["id"] != tid:
                raise ConfirmationError("未核实当前任务由本人负责测试，未写禅道或执行上线，请刷新测试人")
            send_verified_note(self.config, self.db, local_task, request, self._zentao_fetcher)
        elif required and not dry_run:
            view = current_confirmation(self.db, local_task)
            if not view or view["status"] != "sent":
                return MasterReleaseReport(
                    zentao_id=zentao_id, item_type=item_type, title=local_task.get("title") or f"#{zentao_id}",
                    dry_run=False, trigger_source=trigger_source, sql_plan=SqlReleasePlan(),
                    blocked_reason="本单由你负责测试，请在「10.验收」通过验收并确认报告，禅道备注回读成功后才能上线。",
                )

        self_gl_user = self.gitlab.get_current_username()
        author_candidates = [
            x
            for x in (
                self_gl_user,
                os.environ.get("ZENTAO_ACCOUNT", "").strip(),
                "mengtian",
                "孟田",
            )
            if x
        ]
        zt_title, note_text = self._collect_zentao_delivery_note(
            item_type=item_type,
            zentao_id=zentao_id,
            ws_dir=ws_dir,
            author_names=author_candidates,
        )
        title = (
            zt_title
            or str((local_task or {}).get("title") or "").strip()
            or f"#{zentao_id}"
        )

        sql_pending_dir = (ws_dir / "sql" / "pending") if ws_dir else None
        sql_plan = build_sql_release_plan(
            zentao_note_text=note_text,
            sql_pending_dir=sql_pending_dir,
            trigger_message=trigger_message,
            row_counter=self._row_counter,
            prod_query=self._prod_query,
            small_table_max_rows=self.config.master_release.small_table_max_rows,
            schedule_hour=self.config.master_release.schedule_hour,
            schedule_minute=self.config.master_release.schedule_minute,
            default_schema=self.config.master_release.default_schema,
        )
        if strategy_override in ("AUTO", "TIMER") and sql_plan.has_pending_sql:
            sql_plan.execution_strategy = strategy_override
            if strategy_override == "TIMER" and not sql_plan.scheduled_time_ms:
                from mt_pipeline.sql_risk import compute_next_schedule_time

                ms, ts_s = compute_next_schedule_time(
                    hour=self.config.master_release.schedule_hour,
                    minute=self.config.master_release.schedule_minute,
                )
                sql_plan.scheduled_time_ms = ms
                sql_plan.scheduled_time_str = ts_s

        report = MasterReleaseReport(
            zentao_id=zentao_id,
            item_type=item_type,
            title=title,
            dry_run=dry_run,
            trigger_source=trigger_source,
            sql_plan=sql_plan,
            warnings=list(sql_plan.warnings),
        )

        # 若有生产 SQL 且 ODC 已配凭据，只读核查线上是否已有该单关联的已执行/在途 ODC 工单
        odc_cfg = self.config.odc
        if sql_plan.has_sql and odc_cfg.enabled and odc_cfg.username and odc_cfg.password:
            try:
                odc_ro = self._odc_client_factory()
                if hasattr(odc_ro, "find_related_flow_instances"):
                    report.existing_odc_flows = odc_ro.find_related_flow_instances(
                        zentao_id
                    )
            except Exception:
                pass

        partial_errs = sql_plan.partial_conflicts()
        if partial_errs:
            report.blocked_reason = (
                "生产库只读核验发现部分表结构已存在、部分未生效（直接提单将报 Duplicate/冲突，请人工核查）："
                + "；".join(partial_errs)
            )
            return report

        # 1. 查找 GitLab Master MR
        opened_mrs, merged_mrs = self._discover_target_master_mrs(
            zentao_id, local_task=local_task, author_username=self_gl_user
        )
        if not opened_mrs:
            if merged_mrs:
                for proj, m in merged_mrs:
                    report.mrs.append(
                        PromotedMrRecord(
                            project_path=proj,
                            mr_iid=int(m["iid"]),
                            web_url=str(m.get("web_url") or ""),
                            source_branch=str(m.get("source_branch") or ""),
                            old_title=str(m.get("title") or ""),
                            new_title=str(m.get("title") or ""),
                            was_draft=False,
                            assignee_username="",
                            already_merged=True,
                        )
                    )
                if not sql_plan.has_pending_sql:
                    return report
            else:
                report.blocked_reason = (
                    f"未在受管 GitLab 仓库中找到单号 #{zentao_id}（作者 {self_gl_user}）的 open/merged Master MR"
                )
                return report

        # 2. 检查每个 open Master MR 的冲突状态（非 dry_run 时自动尝试合入/自愈）
        checked_open_mrs: List[Tuple[str, Dict[str, Any], Optional[ConflictHealOutcome]]] = []
        for proj, m in opened_mrs:
            fresh_m = self.gitlab.get_mr_fresh(
                proj, int(m["iid"]), wait_merge_check_sec=6.0
            )
            heal_outcome: Optional[ConflictHealOutcome] = None
            if mr_has_conflict(fresh_m):
                if dry_run:
                    report.blocked_reason = (
                        f"Master MR {fresh_m.get('web_url')} 当前与 master 存在合并冲突（正式执行时将自动尝试合入最新 master）"
                    )
                    checked_open_mrs.append((proj, fresh_m, None))
                    continue
                heal_outcome = self._attempt_conflict_heal(
                    zentao_id=zentao_id,
                    item_type=item_type,
                    gitlab_project=proj,
                    mr=fresh_m,
                    local_task=local_task,
                )
                if not heal_outcome.resolved:
                    cf_tip = (
                        f"，冲突文件：{', '.join(heal_outcome.conflict_files)}"
                        if heal_outcome.conflict_files
                        else ""
                    )
                    report.blocked_reason = (
                        f"Master MR ({fresh_m.get('web_url')}) 与最新 master 冲突自动消解失败：{heal_outcome.detail}{cf_tip}。"
                        f"已保留本地仓库干净且未提 ODC 工单/未去 Draft，请人工处理冲突后在控制群发 `#{zentao_id} 提master` 续跑。"
                    )
                    report.mrs.append(
                        PromotedMrRecord(
                            project_path=proj,
                            mr_iid=int(fresh_m["iid"]),
                            web_url=str(fresh_m.get("web_url") or ""),
                            source_branch=str(fresh_m.get("source_branch") or ""),
                            old_title=str(fresh_m.get("title") or ""),
                            new_title=str(fresh_m.get("title") or ""),
                            was_draft=bool(
                                fresh_m.get("draft", fresh_m.get("work_in_progress"))
                            ),
                            assignee_username="",
                            conflict_heal=heal_outcome,
                        )
                    )
                    return report
                fresh_m = self.gitlab.get_mr_fresh(
                    proj, int(m["iid"]), wait_merge_check_sec=8.0
                )
            checked_open_mrs.append((proj, fresh_m, heal_outcome))

        if dry_run:
            for proj, fresh_m, heal_outcome in checked_open_mrs:
                old_t = str(fresh_m.get("title") or "")
                target_asg = "wupy" if required else self.config.master_release.project_assignees.get(proj, "")
                report.mrs.append(
                    PromotedMrRecord(
                        project_path=proj,
                        mr_iid=int(fresh_m["iid"]),
                        web_url=str(fresh_m.get("web_url") or ""),
                        source_branch=str(fresh_m.get("source_branch") or ""),
                        old_title=old_t,
                        new_title=strip_draft_prefix(old_t),
                        was_draft=bool(
                            fresh_m.get("draft", fresh_m.get("work_in_progress"))
                        ),
                        assignee_username=target_asg or self_gl_user,
                        conflict_heal=heal_outcome,
                    )
                )
            return report

        # 3. 若有【尚未在生产执行】的 SQL，先提交 ODC 工单（若生产已全部执行或线上已有在途工单则自动跳过提单）
        in_flight_flows = [f for f in report.existing_odc_flows if f.get("in_flight")]
        if sql_plan.has_pending_sql:
            if in_flight_flows:
                for f in in_flight_flows:
                    report.skipped_existing_odc.append(
                        f"ODC 线上已有在途工单 #{f['id']} ({f['status']})"
                    )
            else:
                if not odc_cfg.enabled:
                    report.blocked_reason = (
                        f"检测到 {len(sql_plan.items)} 条待执行生产 SQL，但 config.yaml 中 odc.enabled=false；"
                        "为防止先合代码漏执行 SQL，已暂停将 Master MR 去 Draft，请启用 ODC 配置或手工提完 SQL 后处理。"
                    )
                    return report
                if not odc_cfg.username or not odc_cfg.password:
                    report.blocked_reason = (
                        f"检测到待执行生产 SQL，但尚未在 config.yaml 填写 odc.username / odc.password；"
                        f"已保留 Master MR 为 Draft，请补全配置后在控制群发 `#{zentao_id} 提master`。"
                    )
                    return report

                # 过滤本地台账已提交过的同指纹环境 SQL（防重试时重复提单）
                with self._state_lock:
                    submitted_map = dict(
                        self._state.get("submitted_odc_fingerprints") or {}
                    )

                pending_envs: List[str] = []
                for env_k in sql_plan.envs_with_sql(pending_only=True):
                    env_sql = sql_plan.build_sql_for_env(env_k, pending_only=True)
                    fp = self._sql_odc_fingerprint(zentao_id, env_k, env_sql)
                    if fp in submitted_map:
                        prev = submitted_map[fp]
                        report.skipped_existing_odc.append(
                            f"{ENV_LABELS.get(env_k, env_k)}(已提单 id={prev.get('flow_ids')})"
                        )
                    else:
                        pending_envs.append(env_k)

                if pending_envs:
                    try:
                        odc = self._odc_client_factory()
                        dbs = odc.list_databases()
                        resolved_targets: Dict[str, ResolvedOdcDatabase] = {}
                        for env_k in pending_envs:
                            t_cfg = odc_cfg.targets.get(env_k)
                            if not t_cfg or not t_cfg.enabled:
                                raise OdcError(
                                    f"待执行 SQL 涉及 {ENV_LABELS.get(env_k, env_k)} ({env_k})，但 config.yaml 中未启用 odc.targets.{env_k}"
                                )
                            resolved_targets[env_k] = odc.resolve_database(
                                env_k,
                                explicit_database_id=t_cfg.database_id,
                                explicit_project_id=t_cfg.project_id,
                                schema_name=t_cfg.schema_name,
                                keywords=t_cfg.keywords,
                                cached_databases=dbs,
                            )

                        # 构造仅包含尚未在生产执行且未提过单的环境子计划
                        filtered_plan = SqlReleasePlan(
                            items=[
                                SqlItem_copy
                                for it in sql_plan.items
                                for SqlItem_copy in [
                                    type(it)(
                                        sql=it.sql,
                                        stmt_type=it.stmt_type,
                                        table_name=it.table_name,
                                        schema_name=it.schema_name,
                                        target_envs=[
                                            e
                                            for e in it.pending_envs
                                            if e in pending_envs
                                        ],
                                        source=it.source,
                                        purpose=it.purpose,
                                        risk_level=it.risk_level,
                                        risk_reason=it.risk_reason,
                                        table_rows=dict(it.table_rows),
                                    )
                                ]
                                if SqlItem_copy.target_envs
                            ],
                            execution_strategy=sql_plan.execution_strategy,
                            scheduled_time_ms=sql_plan.scheduled_time_ms,
                            scheduled_time_str=sql_plan.scheduled_time_str,
                        )
                        tickets = odc.submit_sql_plan(
                            filtered_plan,
                            zentao_id=zentao_id,
                            title=title,
                            resolved_targets=resolved_targets,
                            ticket_mode=odc_cfg.ticket_mode,
                            error_strategy=odc_cfg.error_strategy,
                            timeout_hours=odc_cfg.timeout_hours,
                            generate_rollback_plan=odc_cfg.generate_rollback_plan,
                        )
                        report.odc_tickets.extend(tickets)

                        with self._state_lock:
                            sub_store = self._state.setdefault(
                                "submitted_odc_fingerprints", {}
                            )
                            now_iso = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                            for tk in tickets:
                                for env_k in tk.env_keys:
                                    env_sql = sql_plan.build_sql_for_env(
                                        env_k, pending_only=True
                                    )
                                    fp = self._sql_odc_fingerprint(
                                        zentao_id, env_k, env_sql
                                    )
                                    sub_store[fp] = {
                                        "flow_ids": tk.flow_instance_ids,
                                        "urls": tk.ticket_urls,
                                        "strategy": tk.execution_strategy,
                                        "at": now_iso,
                                    }
                            self._save_state()
                    except Exception as exc:
                        report.blocked_reason = (
                            f"提交 ODC 生产 SQL 工单失败：{exc}。为安全起见暂未将 Master MR 去 Draft，处理后发 `#{zentao_id} 提master` 可幂等续跑。"
                        )
                        return report

        # 4. 将各 open Master MR 去 Draft 并指派组长 + 回读核验
        for proj, fresh_m, heal_outcome in checked_open_mrs:
            mr_iid = int(fresh_m["iid"])
            old_title = str(fresh_m.get("title") or "")
            new_title = strip_draft_prefix(old_title)
            was_draft = bool(fresh_m.get("draft", fresh_m.get("work_in_progress")))
            target_assignee = "wupy" if required else self.config.master_release.project_assignees.get(proj, "").strip()

            assignee_ids: Optional[List[int]] = None
            final_assignee_name = target_assignee
            if target_assignee:
                uid = self.gitlab.resolve_user_id(target_assignee)
                assignee_ids = [uid]
            else:
                cur_asgs = fresh_m.get("assignees") or []
                final_assignee_name = (
                    ",".join(str(u.get("username") or "") for u in cur_asgs)
                    or self_gl_user
                )

            cur_asg_names = [
                str(u.get("username") or "") for u in (fresh_m.get("assignees") or [])
            ]
            need_update = (
                was_draft
                or new_title != old_title
                or (target_assignee and cur_asg_names != [target_assignee])
            )
            if need_update:
                self.gitlab.update_mr(
                    proj,
                    mr_iid,
                    title=new_title,
                    assignee_ids=assignee_ids,
                )
                verified = self.gitlab.get_mr_fresh(
                    proj, mr_iid, wait_merge_check_sec=2.0
                )
                v_draft = bool(verified.get("draft", verified.get("work_in_progress")))
                v_asgs = [
                    str(u.get("username") or "")
                    for u in (verified.get("assignees") or [])
                ]
                if v_draft:
                    report.blocked_reason = (
                        f"Master MR {verified.get('web_url')} 更新后回读仍处于 Draft 状态，请检查 GitLab 标题或状态"
                    )
                    return report
                if target_assignee and target_assignee not in v_asgs:
                    report.blocked_reason = (
                        f"Master MR {verified.get('web_url')} 指派 `{target_assignee}` 回读不一致（实际: {v_asgs}）"
                    )
                    return report

            with self._state_lock:
                self._state.setdefault("promoted_mrs", {})[f"{proj}!{mr_iid}"] = {
                    "zentao_id": zentao_id,
                    "assignee": final_assignee_name,
                    "at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                }
                self._save_state()

            report.mrs.append(
                PromotedMrRecord(
                    project_path=proj,
                    mr_iid=mr_iid,
                    web_url=str(fresh_m.get("web_url") or ""),
                    source_branch=str(fresh_m.get("source_branch") or ""),
                    old_title=old_title,
                    new_title=new_title,
                    was_draft=was_draft,
                    assignee_username=final_assignee_name,
                    conflict_heal=heal_outcome,
                )
            )

        # 若在 mt_pipeline.db 中存在对应任务，写入一条审计事件便于 Web 控制台查看
        if local_task and local_task.get("id"):
            try:
                self.db.add_event(
                    int(local_task["id"]),
                    "master_released",
                    f"已执行 Master 上线准备（来源: {trigger_source}，SQL策略: {sql_plan.execution_strategy}）",
                    {
                        "mrs": [m.web_url for m in report.mrs],
                        "odc_tickets": [
                            {"ids": t.flow_instance_ids, "urls": t.ticket_urls}
                            for t in report.odc_tickets
                        ],
                    },
                )
            except Exception:
                pass

        return report


def format_master_release_markdown(report: MasterReleaseReport) -> str:
    """生成上线报告，供页面、轨迹及手动指令回执使用。"""
    mode_tag = "【预检 Dry-Run】" if report.dry_run else ""
    if report.ok:
        header = f"### 🚀 {mode_tag}Master 上线自动化已完成 `#{report.zentao_id}`"
    else:
        header = f"### ⚠️ {mode_tag}Master 上线自动化需你介入 `#{report.zentao_id}`"

    lines: List[str] = [
        header,
        f"- **任务**：`{report.item_type}-{report.zentao_id}` {report.title}",
        f"- **触发来源**：{report.trigger_source}",
    ]

    if report.blocked_reason:
        lines.append(f"- **阻断原因**：{report.blocked_reason}")

    # 1. Master MR 处理情况
    if report.mrs:
        lines.append("\n**1. GitLab Master MR**")
        for m in report.mrs:
            if m.already_merged:
                lines.append(f"- `{m.project_path}!{m.mr_iid}`：已是 **merged** 状态（{m.web_url}）")
                continue
            heal_note = ""
            if m.conflict_heal and m.conflict_heal.resolved:
                heal_note = f"（✨ 冲突自愈：{m.conflict_heal.detail}）"
            action_verb = "将去 Draft 并指派" if report.dry_run else "已去 Draft 并指派"
            if not report.ok and not report.dry_run:
                action_verb = "当前状态（尚未转正）"
            lines.append(
                f"- [{m.project_path}!{m.mr_iid}]({m.web_url})：{action_verb} **`{m.assignee_username or '-'}`**{heal_note}"
            )

    # 2. 生产 SQL 与 ODC 工单情况
    plan = report.sql_plan
    lines.append("\n**2. 生产 SQL 与 ODC 工单**")
    if not plan.has_sql:
        lines.append("- 无待执行生产 SQL（无需提 ODC 工单）")
    else:
        if plan.execution_strategy == "ALREADY_EXECUTED":
            strat_zh = "✅ **全部已在生产库执行生效（无需再提 ODC 工单）**"
        elif plan.execution_strategy == "AUTO":
            strat_zh = "⚡ **立即执行 (AUTO)**（判定不影响业务）"
        else:
            strat_zh = f"🕙 **定时执行 (TIMER: `{plan.scheduled_time_str}`)**"
        lines.append(f"- 执行策略：{strat_zh}")
        for idx, it in enumerate(plan.items, 1):
            env_tags: List[str] = []
            for e in it.target_envs:
                lbl = ENV_LABELS.get(e, e)
                if e in it.executed_envs:
                    env_tags.append(f"✓{lbl}已执行")
                elif e in it.partial_conflict_envs:
                    env_tags.append(f"⚠{lbl}半截冲突")
                else:
                    env_tags.append(f"{lbl}待执行")
            envs_zh = " / ".join(env_tags)
            lines.append(
                f"  {idx}. `[{envs_zh}]` `{it.stmt_type}` `{it.table_name or '-'}` — {it.risk_reason}"
            )
        if report.existing_odc_flows:
            flow_links = " / ".join(
                f"[#{f['id']} ({f['status']})]({f['url']})"
                for f in report.existing_odc_flows[:5]
            )
            lines.append(f"- 🔎 **ODC 线上关联工单**：{flow_links}")
        if report.odc_tickets:
            for tk in report.odc_tickets:
                links = (
                    " / ".join(
                        f"[#{fid}]({url})"
                        for fid, url in zip(tk.flow_instance_ids, tk.ticket_urls)
                    )
                    or "已提交"
                )
                lines.append(f"- ✅ **本次新提 ODC 工单**：{tk.database_summary} → {links}")
        elif report.skipped_existing_odc:
            lines.append(
                f"- ℹ️ **幂等跳过已提工单**：{', '.join(report.skipped_existing_odc)}"
            )
        elif report.dry_run and plan.has_pending_sql:
            lines.append("- （预检模式未实际提交 ODC 工单）")

    # 3. 非 SQL 人工待办高亮提醒（防巡检漏配 XXL-JOB / 权限 / Nacos）
    if plan.non_sql_todos:
        lines.append("\n**3. 🔔 仍需你留意的非 SQL 上线事项**")
        for todo in plan.non_sql_todos:
            lines.append(f"- ⚠️ {todo}")

    for w in report.warnings:
        lines.append(f"\n> 提示：{w}")

    return "\n".join(lines)


# ==================== 4. 常驻 0 额度后台轮询守护线程 ====================


class MasterReleasePoller:
    """后台轮询『订单组代码提交通知群』，捕捉测试 @本人 的提 master 信号并自动执行。"""

    def __init__(
        self,
        config: AppConfig,
        coordinator: MasterReleaseCoordinator,
        notifier: ShaniuNotifier,
    ) -> None:
        self.config = config
        self.coordinator = coordinator
        self.notifier = notifier
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._self_info: Optional[Dict[str, str]] = None
        self._last_polled_at: str = ""
        self._last_error: str = ""
        self._handled_count: int = 0

    def get_status(self) -> Dict[str, Any]:
        mc = self.config.master_release
        with self.coordinator._state_lock:
            since_time = str(self.coordinator._state.get("since_time") or "")
        return {
            "enabled": mc.enabled,
            "alive": bool(self._thread and self._thread.is_alive()),
            "notify_group_name": mc.notify_group_name,
            "notify_group_id_configured": bool((mc.notify_group_id or "").strip()),
            "mention_names": list(mc.mention_names),
            "poll_interval_sec": mc.poll_interval_sec,
            "since_time": since_time,
            "last_polled_at": self._last_polled_at,
            "last_error": self._last_error,
            "handled_count": self._handled_count,
            "project_assignees": dict(mc.project_assignees),
            "small_table_max_rows": mc.small_table_max_rows,
            "schedule_time": f"{mc.schedule_hour:02d}:{mc.schedule_minute:02d}",
        }

    def start(self) -> None:
        if not self.config.master_release.enabled:
            return
        if self._thread and self._thread.is_alive():
            return
        self._thread = threading.Thread(
            target=self._loop,
            name="mt-master-release-poller",
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()

    def _get_self_open_id(self) -> str:
        if self._self_info is None:
            try:
                self._self_info = get_self_dingtalk_info(self.config)
            except Exception:
                self._self_info = {}
        return str((self._self_info or {}).get("open_id") or "").strip()

    def _resolve_watch_group_id(self) -> str:
        mr_cfg = self.config.master_release
        if mr_cfg.notify_group_id.strip():
            return mr_cfg.notify_group_id.strip()
        if not mr_cfg.notify_group_name.strip():
            return ""
        try:
            out = _run_dws(
                self.config,
                ["chat", "+chat-search", "--keyword", mr_cfg.notify_group_name.strip()],
                timeout=20,
            )
            groups = ((out.get("result") or {}).get("groups")) or []
            ids = {g["openConversationId"] for g in groups if isinstance(g, dict)
                   and g.get("openConversationId") and str(g.get("title") or "").strip() == mr_cfg.notify_group_name.strip()}
            if len(ids) == 1:
                mr_cfg.notify_group_id = ids.pop()
                return mr_cfg.notify_group_id
        except Exception:
            return ""
        return ""

    def poll_once(self) -> Dict[str, Any]:
        mr_cfg = self.config.master_release
        if not mr_cfg.enabled:
            return {"handled": 0, "skipped": True}
        group_id = self._resolve_watch_group_id()
        if not group_id:
            return {"handled": 0, "skipped": True, "reason": "no_group_id"}

        with self.coordinator._state_lock:
            since_time = str(
                self.coordinator._state.get("since_time")
                or datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            )
            seen = set(self.coordinator._state.get("seen_msg_ids") or [])
            deferred_counts: Dict[str, int] = dict(
                self.coordinator._state.get("deferred_quote_counts") or {}
            )

        out = _run_dws(
            self.config,
            [
                "chat",
                "message",
                "list",
                "--group",
                group_id,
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
        messages_sorted = sorted(
            [m for m in messages if isinstance(m, dict)],
            key=lambda m: str(m.get("createTime") or ""),
        )

        self_oid = self._get_self_open_id()
        self_names = tuple(mr_cfg.mention_names or ["孟田"])
        handled = 0
        latest_time = since_time
        advance_cursor = True

        for m in messages_sorted:
            mid = str(m.get("openMessageId") or "").strip()
            ctime = str(m.get("createTime") or "").strip()
            if not mid or mid in seen:
                if advance_cursor and ctime and ctime > latest_time:
                    latest_time = ctime
                continue

            signal, defer_quote = parse_master_release_message(
                m, self_open_id=self_oid, self_names=self_names
            )
            if defer_quote and deferred_counts.get(mid, 0) < 1:
                deferred_counts[mid] = deferred_counts.get(mid, 0) + 1
                advance_cursor = False
                continue

            seen.add(mid)
            deferred_counts.pop(mid, None)
            if advance_cursor and ctime and ctime > latest_time:
                latest_time = ctime

            if not signal:
                continue

            # 持久化已消费游标后再执行（防止长耗时编译/网络期间重复触发同一条消息）
            with self.coordinator._state_lock:
                self.coordinator._state["since_time"] = latest_time
                self.coordinator._state["seen_msg_ids"] = list(seen)
                self.coordinator._state["deferred_quote_counts"] = deferred_counts
                self.coordinator._save_state()

            trig_src = (
                f"「{mr_cfg.notify_group_name}」{signal.sender_name} 通知"
                f"（{signal.create_time}）"
            )
            self.coordinator.execute_release(
                zentao_id=signal.zentao_id,
                item_type=signal.item_type,
                trigger_source=trig_src,
                trigger_message=signal.raw_text,
                origin=dict(account=self_oid),
                dry_run=False,
            )
            handled += 1

        with self.coordinator._state_lock:
            self.coordinator._state["since_time"] = latest_time
            self.coordinator._state["seen_msg_ids"] = list(seen)
            self.coordinator._state["deferred_quote_counts"] = deferred_counts
            self.coordinator._save_state()

        self._last_polled_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        self._last_error = ""
        self._handled_count += handled
        return {"handled": handled, "polled_at": self._last_polled_at}

    def _loop(self) -> None:
        interval = max(15, int(self.config.master_release.poll_interval_sec or 30))
        while not self._stop_event.is_set():
            try:
                self.coordinator.followups.tick()
            except Exception as exc:
                self._last_error = f"上线后核验失败（{type(exc).__name__}）"
            try:
                self.poll_once()
            except Exception as exc:
                self._last_error = str(exc)[:240]
            self._stop_event.wait(interval)
