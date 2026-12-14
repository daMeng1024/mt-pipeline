"""GitLab MR 评审意见（changes-requested）0 AI 额度轮询、批量打包、防抖与熔断升级模块。

设计要点：
1. 复用本机已登录的 glab 与 mr_deliver._build_deliver_env()（按 config.yaml 的 no_proxy_hosts 自动绕过内网代理）。
2. 状态持久化复用 tasks.extra_context_json["mr_watch"]，不新建数据库表。
3. 解决“一个 MR 发多条评论”痛点：
   - 批量聚合：同一次轮询拉到的多条行内/总评评论合并打包，只发一条汇总提醒，点一次修复合并改完、只编一次；
   - 静默防抖（quiet_window_sec）：开启自动模式时，若最新评论距今不足防抖窗口则继续攒着，等审核人评完再一次性开工；
   - 运行中不打断：任务正在修代码或编译时，新评论只静默入队，绝不中断当前进程。
4. 双重防烧额度熔断：max_retries（最大修复轮次）+ escalate_after_min（超时升级）+ 单任务总预算上限。
"""

from __future__ import annotations

import json
import re
import subprocess
import threading
import urllib.parse
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from mt_pipeline.config import AppConfig
from mt_pipeline.db import Database
from mt_pipeline.mr_deliver import _build_deliver_env


class MrWatchError(RuntimeError):
    pass


def _parse_iso_dt(raw: str) -> Optional[datetime]:
    s = (raw or "").strip()
    if not s:
        return None
    try:
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            return dt.replace(tzinfo=datetime.now().astimezone().tzinfo)
        return dt.astimezone(timezone.utc)
    except ValueError:
        pass
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S"):
        try:
            dt = datetime.strptime(s[:19], fmt)
            return dt.replace(tzinfo=datetime.now().astimezone().tzinfo).astimezone(
                timezone.utc
            )
        except ValueError:
            continue
    return None


def _run_glab_api(
    endpoint: str,
    timeout: int = 25,
    config: Optional[AppConfig] = None,
    hostname: str = "",
) -> Any:
    cmd = ["glab", "api"]
    if hostname:
        cmd.extend(["--hostname", hostname])
    cmd.append(endpoint)
    try:
        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            env=_build_deliver_env(config),
            timeout=timeout,
        )
    except FileNotFoundError as exc:
        raise MrWatchError("未找到 glab 命令，无法轮询 GitLab MR 评审意见") from exc
    except subprocess.TimeoutExpired as exc:
        raise MrWatchError(f"调用 glab api 超时: {endpoint}") from exc

    if proc.returncode != 0:
        err = (proc.stderr or proc.stdout or "").strip()[:300]
        raise MrWatchError(f"glab api 失败 (exit={proc.returncode}): {err}")
    raw = (proc.stdout or "").strip()
    if not raw:
        return None
    try:
        return json.loads(raw)
    except json.JSONDecodeError as exc:
        raise MrWatchError(f"glab api 返回非 JSON: {raw[:200]}") from exc


def get_self_gitlab_username(
    config: Optional[AppConfig] = None, hostname: str = ""
) -> str:
    data = _run_glab_api("user", config=config, hostname=hostname)
    if isinstance(data, dict):
        return str(data.get("username") or "").strip()
    return ""


def _get_git_origin_url(repo_path: str | Path) -> str:
    p = Path(repo_path)
    if not p.exists():
        return ""
    proc = subprocess.run(
        ["git", "-C", str(p), "remote", "get-url", "origin"],
        capture_output=True,
        text=True,
        timeout=10,
    )
    if proc.returncode != 0:
        return ""
    return (proc.stdout or "").strip()


def detect_gitlab_hostname(repo_path: str | Path) -> str:
    """从仓库 origin URL 提取 GitLab 域名（如 gitlab.epean.cn），避免 glab 默认打到 gitlab.com。"""
    origin = _get_git_origin_url(repo_path)
    if not origin:
        return ""
    m_http = re.match(r"^(?:https?|ssh)://(?:[^@/]+@)?([^/:]+)", origin, re.IGNORECASE)
    if m_http:
        return m_http.group(1).strip()
    m_scp = re.match(r"^(?:[^@]+@)?([^:]+):", origin)
    if m_scp:
        return m_scp.group(1).strip()
    return ""


def detect_gitlab_project_path(repo_path: str | Path) -> str:
    """从仓库 origin URL 提取 GitLab 项目路径（如 root/trade_cloud）。"""
    origin = _get_git_origin_url(repo_path)
    if not origin:
        return ""
    proj = re.sub(r"^(?:(?:https?|ssh)://[^/]+/|[^@]+@[^:]+:)", "", origin)
    proj = re.sub(r"\.git$", "", proj)
    return proj.strip("/")


def discover_open_mrs(
    repo_path: str | Path,
    branch_name: str,
    config: Optional[AppConfig] = None,
) -> Tuple[str, List[Dict[str, Any]]]:
    """查询该仓库当前分支对应的所有 open 状态 MR。"""
    project_path = detect_gitlab_project_path(repo_path)
    hostname = detect_gitlab_hostname(repo_path)
    if not project_path or not branch_name:
        return project_path, []
    enc_proj = urllib.parse.quote(project_path, safe="")
    enc_branch = urllib.parse.quote(branch_name, safe="")
    data = _run_glab_api(
        f"projects/{enc_proj}/merge_requests?state=opened&source_branch={enc_branch}&per_page=20",
        config=config,
        hostname=hostname,
    )
    mrs: List[Dict[str, Any]] = []
    if isinstance(data, list):
        for m in data:
            if not isinstance(m, dict):
                continue
            mrs.append(
                {
                    "iid": int(m["iid"]),
                    "target": str(m.get("target_branch") or ""),
                    "web_url": str(m.get("web_url") or ""),
                    "state": str(m.get("state") or "opened"),
                }
            )
    return project_path, mrs


def fetch_mr_review_comments(
    project_path: str,
    mrs: List[Dict[str, Any]],
    *,
    self_username: str,
    seen_note_ids: List[int],
    config: Optional[AppConfig] = None,
    hostname: str = "",
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """只读拉取所有追踪 MR 的最新状态与新增非本人人工评审评论。
    返回 (updated_mrs, new_comments)。
    """
    enc_proj = urllib.parse.quote(project_path, safe="")
    seen_set = {int(x) for x in seen_note_ids}
    updated_mrs: List[Dict[str, Any]] = []
    new_comments: List[Dict[str, Any]] = []

    for mr in mrs:
        iid = int(mr["iid"])
        mr_info = _run_glab_api(
            f"projects/{enc_proj}/merge_requests/{iid}",
            config=config,
            hostname=hostname,
        )
        state = str(mr_info.get("state") or mr.get("state") or "opened") if isinstance(mr_info, dict) else "opened"
        web_url = str((mr_info or {}).get("web_url") or mr.get("web_url") or "")
        target = str((mr_info or {}).get("target_branch") or mr.get("target") or "")
        updated_mrs.append(
            {"iid": iid, "target": target, "web_url": web_url, "state": state}
        )
        if state != "opened":
            continue

        discussions = _run_glab_api(
            f"projects/{enc_proj}/merge_requests/{iid}/discussions?per_page=100",
            config=config,
            hostname=hostname,
        )
        if not isinstance(discussions, list):
            continue

        for disc in discussions:
            if not isinstance(disc, dict):
                continue
            disc_id = str(disc.get("id") or "")
            notes = disc.get("notes") or []
            if not isinstance(notes, list):
                continue
            for note in notes:
                if not isinstance(note, dict):
                    continue
                if note.get("system"):
                    continue
                nid = note.get("id")
                if nid is None:
                    continue
                nid_int = int(nid)
                if nid_int in seen_set:
                    continue
                # 若是可解决讨论且已标记 resolved，跳过
                if note.get("resolvable") and note.get("resolved"):
                    continue
                author = note.get("author") if isinstance(note.get("author"), dict) else {}
                uname = str(author.get("username") or "").strip()
                if self_username and uname == self_username:
                    continue
                body = str(note.get("body") or "").strip()
                if not body:
                    continue
                pos = note.get("position") if isinstance(note.get("position"), dict) else {}
                file_path = str(pos.get("new_path") or pos.get("old_path") or "")
                line = pos.get("new_line") or pos.get("old_line")
                new_comments.append(
                    {
                        "note_id": nid_int,
                        "discussion_id": disc_id,
                        "mr_iid": iid,
                        "mr_target": target,
                        "mr_url": web_url,
                        "author": str(author.get("name") or uname or "审核人"),
                        "author_username": uname,
                        "body": body,
                        "file_path": file_path,
                        "line": line,
                        "created_at": str(note.get("created_at") or ""),
                    }
                )

    new_comments.sort(key=lambda c: (c.get("created_at") or "", c.get("note_id") or 0))
    return updated_mrs, new_comments


def is_within_quiet_window(
    comments: List[Dict[str, Any]],
    quiet_window_sec: int,
    *,
    now: Optional[datetime] = None,
) -> Tuple[bool, int]:
    """防抖静默窗口判断：最新一条评论距今不足 quiet_window_sec 秒时返回 (True, 剩余秒数)。"""
    if quiet_window_sec <= 0 or not comments:
        return False, 0
    now_utc = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    latest_dt: Optional[datetime] = None
    for c in comments:
        dt = _parse_iso_dt(str(c.get("created_at") or ""))
        if dt and (latest_dt is None or dt > latest_dt):
            latest_dt = dt
    if latest_dt is None:
        return False, 0
    elapsed = (now_utc - latest_dt).total_seconds()
    if elapsed < quiet_window_sec:
        return True, max(1, int(quiet_window_sec - elapsed))
    return False, 0


def evaluate_mr_watch_escalation(
    config: AppConfig,
    task: Dict[str, Any],
    watch: Dict[str, Any],
    *,
    now: Optional[datetime] = None,
) -> Tuple[bool, str]:
    """评估是否命中 retries / escalateAfter / 总预算 三重熔断升级条件。"""
    mw_cfg = config.mr_watch
    fix_rounds = int(watch.get("fix_rounds") or 0)

    if mw_cfg.max_retries > 0 and fix_rounds >= mw_cfg.max_retries:
        return (
            True,
            f"已达 MR 评审修复最大轮次上限（{fix_rounds}/{mw_cfg.max_retries} 轮），已自动停止防止死循环",
        )

    first_trig = str(watch.get("first_triggered_at") or "").strip()
    if mw_cfg.escalate_after_min > 0 and fix_rounds > 0 and first_trig:
        start_dt = _parse_iso_dt(first_trig)
        if start_dt:
            now_utc = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
            elapsed_min = (now_utc - start_dt).total_seconds() / 60.0
            if elapsed_min >= mw_cfg.escalate_after_min:
                return (
                    True,
                    f"距首轮 MR 返工已过 {int(elapsed_min)} 分钟（上限 {mw_cfg.escalate_after_min} 分钟），触发 escalateAfter 熔断叫人",
                )

    extra = task.get("extra_context") or {}
    override_limit = extra.get("max_task_cost_usd_override")
    budget_limit = float(
        override_limit
        if override_limit is not None
        else (config.pipeline.max_task_cost_usd or 0.0)
    )
    spent = float(task.get("total_cost_usd") or 0.0)
    if budget_limit > 0 and spent >= budget_limit:
        return (
            True,
            f"单任务累计费用 ${spent:.3f} >= 预算上限 ${budget_limit:.2f}，触发费用熔断叫人",
        )

    return False, ""


def format_mr_comments_brief(
    comments: List[Dict[str, Any]],
    *,
    max_items: int = 20,
    max_line_chars: int = 80,
) -> str:
    """将待处理 MR 评审评论整理成「每条一句话」的简洁编号清单（不丢条、不断反引号、不带 ###）。"""
    lines: List[str] = []
    for idx, c in enumerate(comments[:max_items], 1):
        raw_body = str(c.get("body") or "")
        summary = ""
        for raw_ln in raw_body.splitlines():
            cand = re.sub(r"^[#>*\-\s]+", "", raw_ln).strip()
            cand = re.sub(r"\*\*(.+?)\*\*", r"\1", cand)
            cand = cand.replace("`", "").strip()
            cand = re.sub(r"\s+", " ", cand)
            if cand:
                summary = cand
                break
        if not summary:
            summary = "（空评论）"
        if len(summary) > max_line_chars:
            summary = summary[: max(20, max_line_chars - 1)].rstrip() + "…"

        fp = str(c.get("file_path") or "").strip()
        loc = ""
        if fp:
            base = fp.rsplit("/", 1)[-1]
            loc = f"`{base}:{c['line']}` " if c.get("line") else f"`{base}` "
        author = str(c.get("author") or "审核人").strip()
        lines.append(f"{idx}. {loc}（{author}）：{summary}")

    if len(comments) > max_items:
        lines.append(f"... 另有 {len(comments) - max_items} 条，请前往控制台查看完整清单")
    return "\n".join(lines)


def format_mr_comments_for_fix(comments: List[Dict[str, Any]]) -> str:
    """把同一批多条 MR 评审评论按 MR/文件整理成结构化修复清单，一次合并修完。"""
    lines: List[str] = [
        f"本次共聚合 {len(comments)} 条 GitLab MR 评审意见，请一次性核实并合并修复：",
        "",
    ]
    for idx, c in enumerate(comments, 1):
        loc = ""
        if c.get("file_path"):
            loc = f" `{c['file_path']}" + (f":{c['line']}" if c.get("line") else "") + "`"
        mr_tag = f"!{c.get('mr_iid', '')}({c.get('mr_target', '')})"
        lines.append(
            f"{idx}. [{mr_tag}]{loc} **{c.get('author', '审核人')}** ({c.get('created_at', '')}):\n"
            f"   {c.get('body', '').strip()}"
        )
    return "\n".join(lines)


def init_mr_watch_state(
    project_path: str,
    mrs: List[Dict[str, Any]],
    *,
    existing: Optional[Dict[str, Any]] = None,
    hostname: str = "",
) -> Dict[str, Any]:
    prev = dict(existing or {})
    return {
        "enabled": bool(mrs),
        "hostname": hostname or str(prev.get("hostname") or ""),
        "project_path": project_path or prev.get("project_path", ""),
        "mrs": mrs or prev.get("mrs", []),
        "seen_note_ids": list(prev.get("seen_note_ids") or []),
        "pending_comments": list(prev.get("pending_comments") or []),
        "handled_comments": list(prev.get("handled_comments") or []),
        "fix_rounds": int(prev.get("fix_rounds") or 0),
        "first_triggered_at": str(prev.get("first_triggered_at") or ""),
        "last_polled_at": str(prev.get("last_polled_at") or ""),
        "escalated": bool(prev.get("escalated") or False),
        "escalate_reason": str(prev.get("escalate_reason") or ""),
        "waiting_quiet_sec": 0,
        "error_message": "",
    }


class MrReviewPoller:
    """后台 0 AI 额度轮询 DELIVERED 任务的 GitLab MR 评审意见，支持批量打包、静默防抖与熔断升级。"""

    def __init__(self, config: AppConfig, db: Database, runner: Any, notifier: Any) -> None:
        self.config = config
        self.db = db
        self.runner = runner
        self.notifier = notifier
        self._stop_ev = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._self_username_cache: Dict[str, str] = {}

    def start(self) -> None:
        if not self.config.mr_watch.enabled:
            return
        if self._thread and self._thread.is_alive():
            return
        self._thread = threading.Thread(
            target=self._loop, name="mt-mr-review-poller", daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop_ev.set()

    def _get_self_username(self, hostname: str = "") -> str:
        key = hostname or ""
        if key not in self._self_username_cache:
            try:
                self._self_username_cache[key] = get_self_gitlab_username(
                    self.config, hostname=hostname
                )
            except Exception:
                self._self_username_cache[key] = ""
        return self._self_username_cache[key]

    def _task_url(self, task_id: int) -> str:
        return f"{self.config.server.base_url.rstrip('/')}/#task-{task_id}"

    def _notify(self, task_id: int, text: str) -> None:
        ok, msg = self.notifier.send(text)
        self.db.add_event(
            task_id,
            "NOTIFY_SENT" if ok else "NOTIFY_SKIPPED",
            msg,
            {"preview": text[:200]},
        )

    def poll_task(self, task_id: int) -> Dict[str, Any]:
        """拉取单个任务的 MR 状态与新增评审评论（定时轮询与手工“立即拉取”共用）。"""
        task = self.db.get_task(task_id)
        if not task:
            raise MrWatchError(f"任务 #{task_id} 不存在")
        extra = dict(task.get("extra_context") or {})
        watch = dict(extra.get("mr_watch") or {})
        hostname = str(watch.get("hostname") or "") or (
            detect_gitlab_hostname(task["repo_path"]) if task.get("repo_path") else ""
        )

        # 若尚未登记 MR，尝试按分支自动发现
        if not watch.get("mrs"):
            if not task.get("repo_path") or not task.get("branch_name"):
                return {"new_count": 0, "mr_watch": watch, "auto_triggered": False}
            proj, discovered = discover_open_mrs(
                task["repo_path"], task["branch_name"], config=self.config
            )
            watch = init_mr_watch_state(
                proj, discovered, existing=watch, hostname=hostname
            )
            if not watch.get("mrs"):
                watch["last_polled_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                extra["mr_watch"] = watch
                self.db.update_task(task_id, extra_context=extra)
                return {"new_count": 0, "mr_watch": watch, "auto_triggered": False}
        elif hostname and not watch.get("hostname"):
            watch["hostname"] = hostname

        now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        self_user = self._get_self_username(hostname=hostname)
        updated_mrs, new_comments = fetch_mr_review_comments(
            watch["project_path"],
            watch["mrs"],
            self_username=self_user,
            seen_note_ids=watch.get("seen_note_ids") or [],
            config=self.config,
            hostname=hostname,
        )
        watch["mrs"] = updated_mrs
        watch["last_polled_at"] = now_str
        watch["error_message"] = ""

        # 检查是否所有 MR 都已合并或关闭
        open_mrs = [m for m in updated_mrs if m.get("state") == "opened"]
        if not open_mrs:
            was_enabled = bool(watch.get("enabled"))
            watch["enabled"] = False
            watch["waiting_quiet_sec"] = 0
            extra["mr_watch"] = watch
            self.db.update_task(task_id, extra_context=extra)
            if was_enabled:
                states = ", ".join(f"!{m['iid']}({m['state']})" for m in updated_mrs)
                self.db.add_event(
                    task_id,
                    "MR_CLOSED_OR_MERGED",
                    f"追踪的 MR 已全部结束（{states}），自动停止监听，可在仓库池释放槽位 {task.get('repo_slot') or ''}",
                )
                self._notify(
                    task_id,
                    f"【MR 已完结可释放仓库】#{task['zentao_id']} {task['title']}\n"
                    f"MR 状态：{states}\n"
                    f"监听已自动停止，可前往控制台释放仓库槽位 {task.get('repo_slot') or ''}：{self._task_url(task_id)}",
                )
            return {"new_count": 0, "mr_watch": watch, "auto_triggered": False}

        seen = list(watch.get("seen_note_ids") or [])
        pending = list(watch.get("pending_comments") or [])
        for c in new_comments:
            nid = int(c["note_id"])
            if nid not in seen:
                seen.append(nid)
                pending.append(c)
        watch["seen_note_ids"] = seen
        watch["pending_comments"] = pending

        is_busy = self.runner.is_running(task_id)
        if new_comments:
            preview = "；".join(
                f"{c['author']}: {c['body'][:45]}" for c in new_comments[:3]
            )
            ev_type = "MR_COMMENTS_QUEUED_WHILE_RUNNING" if is_busy else "MR_CHANGES_REQUESTED"
            self.db.add_event(
                task_id,
                ev_type,
                f"拉取到 {len(new_comments)} 条 MR 评审意见（当前待处理共 {len(pending)} 条）：{preview[:260]}",
                {"new_note_ids": [c["note_id"] for c in new_comments]},
            )

        # 检查是否命中熔断
        should_esc, esc_reason = evaluate_mr_watch_escalation(self.config, task, watch)
        auto_triggered = False

        if should_esc and pending:
            already_esc = bool(watch.get("escalated"))
            watch["escalated"] = True
            watch["escalate_reason"] = esc_reason
            watch["waiting_quiet_sec"] = 0
            extra["mr_watch"] = watch
            self.db.update_task(task_id, extra_context=extra)
            if not already_esc or new_comments:
                self.db.add_event(
                    task_id, "MR_WATCH_ESCALATED", f"MR 评审闭环触发熔断升级：{esc_reason}"
                )
                self._notify(
                    task_id,
                    f"【MR 评审修复熔断叫人】#{task['zentao_id']} {task['title']}\n"
                    f"原因：{esc_reason}\n"
                    f"待处理评论：{len(pending)} 条，请人工介入：{self._task_url(task_id)}",
                )
            return {"new_count": len(new_comments), "mr_watch": watch, "auto_triggered": False}

        # 未命中熔断：半自动模式打包发汇总提醒；自动模式等静默窗口满后一次性打包触发
        if self.config.mr_watch.auto_fix and pending and not is_busy and task.get("status") == "DELIVERED":
            in_quiet, remain = is_within_quiet_window(
                pending, self.config.mr_watch.quiet_window_sec
            )
            if in_quiet:
                watch["waiting_quiet_sec"] = remain
                extra["mr_watch"] = watch
                self.db.update_task(task_id, extra_context=extra)
                if new_comments:
                    self.db.add_event(
                        task_id,
                        "MR_WATCH_DEBOUNCE",
                        f"审核人刚发表评论，进入静默防抖等待（约 {remain}s），待评完后一次性打包修复",
                    )
                return {"new_count": len(new_comments), "mr_watch": watch, "auto_triggered": False}

            # 防抖窗口已满：打包消费全部 pending_comments，一次性启动修复
            watch["waiting_quiet_sec"] = 0
            self.trigger_batch_fix(
                task_id,
                note_ids=None,
                extra_note="",
                fresh_session=True,
                override_escalation=False,
                watch_override=watch,
            )
            auto_triggered = True
            task_refreshed = self.db.get_task(task_id) or task
            watch = dict((task_refreshed.get("extra_context") or {}).get("mr_watch") or watch)
            return {"new_count": len(new_comments), "mr_watch": watch, "auto_triggered": auto_triggered}

        watch["waiting_quiet_sec"] = 0
        extra["mr_watch"] = watch
        self.db.update_task(task_id, extra_context=extra)

        if new_comments:
            busy_hint = "（当前任务运行中，已排队未打断）" if is_busy else "（回复 `2` AI只读核实 / `3` 合并修复，或直接引用说要改哪几条）"
            preview_lines = format_mr_comments_brief(pending)
            self._notify(
                task_id,
                f"【MR 收到 {len(new_comments)} 条新评审意见】#{task['zentao_id']} {task['title']}\n"
                f"待处理合计 {len(pending)} 条 {busy_hint}\n"
                f"{preview_lines}\n\n"
                f"控制台：{self._task_url(task_id)}",
            )

        return {"new_count": len(new_comments), "mr_watch": watch, "auto_triggered": False}

    def trigger_triage(
        self,
        task_id: int,
        *,
        note_ids: Optional[List[int]] = None,
        extra_note: str = "",
        sync: bool = False,
    ) -> Dict[str, Any]:
        """对选中的（或全部）待处理 MR 评论启动只读 AI 核实：不改代码、不消耗待处理队列、不计入返工轮次。"""
        task = self.db.get_task(task_id)
        if not task:
            raise MrWatchError(f"任务 #{task_id} 不存在")
        if self.runner.is_running(task_id):
            raise MrWatchError("任务当前正在运行中，请稍后再发起只读核实")
        extra = dict(task.get("extra_context") or {})
        watch = dict(extra.get("mr_watch") or {})
        pending = list(watch.get("pending_comments") or [])
        if not pending:
            raise MrWatchError("当前没有待处理的 MR 评审评论（可先拉取评审评论）")

        wanted = {int(x) for x in note_ids} if note_ids else None
        chosen = [
            c for c in pending if wanted is None or int(c["note_id"]) in wanted
        ]
        if not chosen:
            raise MrWatchError("未匹配到指定的评审评论")

        comments_text = format_mr_comments_for_fix(chosen)
        self.runner.triage_mr_comments(
            task_id,
            comments_text=comments_text,
            note_ids=[int(c["note_id"]) for c in chosen],
            extra_note=extra_note,
            sync=sync,
        )
        return {
            "ok": True,
            "triage_count": len(chosen),
            "pending_count": len(pending),
        }

    def trigger_batch_fix(
        self,
        task_id: int,
        *,
        note_ids: Optional[List[int]] = None,
        extra_note: str = "",
        fresh_session: bool = True,
        override_escalation: bool = False,
        watch_override: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """把选中的（或全部）待处理 MR 评论一次性打包触发修复（受 retries / escalateAfter 保护）。"""
        task = self.db.get_task(task_id)
        if not task:
            raise MrWatchError(f"任务 #{task_id} 不存在")
        if self.runner.is_running(task_id):
            raise MrWatchError("当前任务正在执行中，为避免打断请等本轮完成后再合并修复")

        extra = dict(task.get("extra_context") or {})
        watch = dict(watch_override if watch_override is not None else (extra.get("mr_watch") or {}))
        pending = list(watch.get("pending_comments") or [])
        if not pending:
            raise MrWatchError("当前暂无待处理的 MR 评审评论")

        should_esc, esc_reason = evaluate_mr_watch_escalation(self.config, task, watch)
        if should_esc and not override_escalation:
            watch["escalated"] = True
            watch["escalate_reason"] = esc_reason
            extra["mr_watch"] = watch
            self.db.update_task(task_id, extra_context=extra)
            raise MrWatchError(f"已触发熔断升级：{esc_reason}（如确认需再修一轮请勾选人工放行）")

        wanted = {int(x) for x in note_ids} if note_ids else None
        chosen: List[Dict[str, Any]] = []
        remaining: List[Dict[str, Any]] = []
        for c in pending:
            if wanted is None or int(c["note_id"]) in wanted:
                chosen.append(c)
            else:
                remaining.append(c)
        if not chosen:
            raise MrWatchError("未匹配到指定的评审评论")

        now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        handled = list(watch.get("handled_comments") or [])
        handled.extend(chosen)
        watch["pending_comments"] = remaining
        watch["handled_comments"] = handled[-100:]
        watch["fix_rounds"] = int(watch.get("fix_rounds") or 0) + 1
        if not watch.get("first_triggered_at"):
            watch["first_triggered_at"] = now_str
        watch["escalated"] = False
        watch["escalate_reason"] = ""
        watch["waiting_quiet_sec"] = 0
        extra["mr_watch"] = watch
        self.db.update_task(task_id, extra_context=extra)

        comments_text = format_mr_comments_for_fix(chosen)
        self.runner.fix_mr_comments(
            task_id,
            comments_text=comments_text,
            note_ids=[int(c["note_id"]) for c in chosen],
            extra_note=extra_note,
            fresh_session=fresh_session,
        )
        return {
            "ok": True,
            "consumed_count": len(chosen),
            "remaining_count": len(remaining),
            "fix_rounds": watch["fix_rounds"],
        }

    def _loop(self) -> None:
        while not self._stop_ev.wait(max(30, int(self.config.mr_watch.poll_interval_sec))):
            if not self.config.mr_watch.enabled:
                continue
            try:
                tasks = self.db.list_tasks(limit=100)
                for t in tasks:
                    if t.get("status") != "DELIVERED":
                        continue
                    if not t.get("repo_slot"):
                        continue
                    watch = (t.get("extra_context") or {}).get("mr_watch") or {}
                    # 若已明确关闭（MR 全部合并/关闭），跳过；若尚未登记（watch 为空），允许后台补挂发现
                    if watch and not watch.get("enabled"):
                        continue
                    try:
                        self.poll_task(t["id"])
                    except Exception as exc:
                        extra = dict(t.get("extra_context") or {})
                        w = dict(extra.get("mr_watch") or {})
                        w["error_message"] = str(exc)[:300]
                        w["last_polled_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                        extra["mr_watch"] = w
                        self.db.update_task(t["id"], extra_context=extra)
            except Exception:
                pass
