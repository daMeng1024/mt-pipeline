"""禅道 Task/Bug 编号解析与只读拉取适配器（复用 zentao-ops 脚本，规避 WSL2 CRLF 坑）。"""

from __future__ import annotations

import html
import importlib.util
import io
import json
import os
import re
import shutil
import subprocess
import sys
import threading
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import quote

from mt_pipeline.config import AppConfig


class ZentaoError(RuntimeError):
    pass


def parse_zentao_ref(
    ref: str,
    explicit_type: Optional[str] = None,
    *,
    base_url: str = "",
) -> Tuple[str, str, str]:
    """解析禅道号或 URL，返回 (item_type, zentao_id, url)。"""
    raw = (ref or "").strip()
    if not raw:
        raise ZentaoError("禅道编号或链接不能为空")

    inferred_type: Optional[str] = None
    zentao_id: Optional[str] = None
    url = ""

    # 匹配 URL: .../task-view-18760.html 或 bug-view-20096.html
    m_url = re.search(r"(task|bug)-view-(\d+)\.html", raw, re.IGNORECASE)
    if m_url:
        inferred_type = m_url.group(1).lower()
        zentao_id = m_url.group(2)
        if raw.startswith(("http://", "https://")):
            url = raw
    else:
        # 匹配 task-18760 / bug-20096 / #18760 / 18760
        m_pref = re.match(r"^(task|bug)[-:_# ]*(\d+)$", raw, re.IGNORECASE)
        if m_pref:
            inferred_type = m_pref.group(1).lower()
            zentao_id = m_pref.group(2)
        else:
            m_num = re.search(r"(\d{3,})", raw)
            if m_num:
                zentao_id = m_num.group(1)

    if not zentao_id:
        raise ZentaoError(f"无法从 '{raw}' 解析出禅道数字编号")

    item_type = (explicit_type or inferred_type or "task").lower()
    if item_type not in ("task", "bug"):
        item_type = "task"

    if not url:
        base = (
            (base_url or "").strip().rstrip("\r\n/")
            or os.environ.get("ZENTAO_URL", "").strip().rstrip("\r\n/")
        )
        if base:
            url = f"{base}/{item_type}-view-{zentao_id}.html"
        else:
            url = f"https://zentao.example.com/zentao/{item_type}-view-{zentao_id}.html"

    return item_type, zentao_id, url


def _keep_link(match: re.Match[str]) -> str:
    url = quote(html.unescape(match.group(1)).strip(), safe="%/:=&?~#+!$,;'@()*[]")
    label = match.group(2)  # 里面可能包着图片，标签留给后面统一处理
    shown = html.unescape(re.sub(r"<[^>]+>", "", label))
    return label if url in shown else f"{label} {url} "


def _strip_html(raw_html: str, *, keep_links: bool = False) -> str:
    if not raw_html:
        return ""
    text = raw_html
    if keep_links:
        text = re.sub(
            r"""(?is)<a\b[^>]*?href=["'](https?://[^"']+)["'][^>]*>(.*?)</a>""", _keep_link, text
        )
    text = re.sub(r"(?i)<br\s*/?>", "\n", text)
    text = re.sub(r"(?i)</(p|div|li|tr|h[1-6])>", "\n", text)
    # 保留图片 src 线索
    text = re.sub(
        r'(?i)<img[^>]+src=["\']([^"\']+)["\'][^>]*>',
        r"[图片: \1]",
        text,
    )
    text = re.sub(r"<[^>]+>", "", text)
    text = html.unescape(text)
    lines = [line.rstrip() for line in text.splitlines()]
    cleaned = "\n".join(lines)
    cleaned = re.sub(r"\n{3,}", "\n\n", cleaned)
    return cleaned.strip()


def clean_zentao_env() -> Dict[str, str]:
    """清理 WSL2 从 Windows 继承环境变量时尾部残留的 \\r。"""
    env = dict(os.environ)
    for k in ("ZENTAO_URL", "ZENTAO_ACCOUNT", "ZENTAO_PASSWORD"):
        if k in env:
            env[k] = env[k].rstrip("\r\n")
    return env


def fetch_zentao_item(
    config: AppConfig, *, item_type: str, zentao_id: str
) -> Dict[str, Any]:
    """调用本地 zentao_api.py 只读查询 Task 或 Bug 详情。"""
    script = Path(config.paths.zentao_api_script)
    if not script.exists():
        raise ZentaoError(f"未找到 zentao_api.py: {script}")

    env = clean_zentao_env()
    missing = [
        k for k in ("ZENTAO_URL", "ZENTAO_ACCOUNT", "ZENTAO_PASSWORD") if not env.get(k)
    ]
    if missing:
        raise ZentaoError(
            f"缺少禅道环境变量: {', '.join(missing)}（如需离线演练，可在录单时勾选跳过禅道拉取）"
        )

    py_bin = config.paths.zentao_python
    if not Path(py_bin).exists():
        py_bin = "python3"

    cmd_name = "zentao_bug_get" if item_type == "bug" else "zentao_task_get"
    payload = json.dumps({"id": int(zentao_id)})
    proc = subprocess.run(
        [py_bin, str(script), cmd_name, payload],
        capture_output=True,
        text=True,
        env=env,
        timeout=60,
    )
    if proc.returncode != 0:
        err = (proc.stderr or proc.stdout or "").strip()
        raise ZentaoError(f"拉取禅道 {item_type}-{zentao_id} 失败: {err[:500]}")

    raw_out = proc.stdout.strip()
    try:
        data = json.loads(raw_out)
    except json.JSONDecodeError as exc:
        raise ZentaoError(
            f"禅道 API 返回非 JSON 内容: {raw_out[:300]}"
        ) from exc

    if isinstance(data, dict) and data.get("error"):
        raise ZentaoError(f"禅道返回错误: {data.get('error')}")
    return data if isinstance(data, dict) else {"raw": data}


def render_zentao_markdown(
    *,
    item_type: str,
    zentao_id: str,
    zentao_url: str,
    data: Dict[str, Any],
    manual_title: Optional[str] = None,
    manual_desc: Optional[str] = None,
    user_notes: str = "",
) -> Tuple[str, str]:
    """提取标题并把禅道详情整理为简洁 Markdown，返回 (title, markdown)。"""
    # zentao_api.py 返回结构为 {"status":"success","task":{...},"actions":[...]} 或 {"bug":{...}}
    inner: Dict[str, Any] = data
    if isinstance(data, dict):
        for wrapper_key in ("task", "bug", "data"):
            candidate = data.get(wrapper_key)
            if isinstance(candidate, dict) and candidate:
                inner = candidate
                break

    title = (
        manual_title
        or inner.get("name")
        or inner.get("title")
        or data.get("name")
        or data.get("title")
        or f"禅道 {item_type}-{zentao_id}"
    )
    title = str(title).strip()

    status = inner.get("status") or ""
    pri = inner.get("pri") or ""
    assigned = inner.get("assignedTo")
    if isinstance(assigned, dict):
        assigned = assigned.get("realname") or assigned.get("account") or ""
    opened_by = inner.get("openedBy")
    if isinstance(opened_by, dict):
        opened_by = opened_by.get("realname") or opened_by.get("account") or ""

    raw_body = inner.get("steps") if item_type == "bug" else inner.get("desc")
    if not raw_body:
        raw_body = inner.get("desc") or inner.get("steps") or ""
    body_text = _strip_html(str(raw_body or ""), keep_links=True)
    if manual_desc:
        body_text = (
            (body_text + "\n\n" + manual_desc).strip()
            if body_text
            else manual_desc.strip()
        )

    parts = [
        f"# [{item_type.upper()}-{zentao_id}] {title}",
        "",
        f"- 链接：{zentao_url}",
        f"- 类型：{item_type} | 状态：{status or '-'} | 优先级：{pri or '-'}",
        f"- 创建人：{opened_by or '-'} | 指派给：{assigned or '-'}",
        "",
        "## 原始描述（待代码/数据核实）",
        "",
        body_text or "（无正文描述）",
    ]

    # 附件线索（兼容顶层或 inner 下）
    files = inner.get("files") or data.get("files")
    if isinstance(files, dict):
        files = list(files.values())
    if isinstance(files, list) and files:
        parts.extend(["", "## 附件列表", ""])
        for f in files:
            if isinstance(f, dict):
                fid = f.get("id", "")
                fname = f.get("title") or f.get("pathname") or "未知附件"
                parts.append(f"- [{fid}] {fname}")

    # 历史备注/动作（zentao_api.py 放在顶层 actions）
    actions = data.get("actions") or inner.get("actions")
    if isinstance(actions, dict):
        actions = list(actions.values())
    if isinstance(actions, list) and actions:
        comment_lines = []
        for a in actions:
            if not isinstance(a, dict):
                continue
            comment = _strip_html(str(a.get("comment") or ""), keep_links=True)
            if not comment:
                continue
            actor = a.get("actor") or ""
            date = a.get("date") or ""
            comment_lines.append(f"### {date} {actor}\n{comment}")
        if comment_lines:
            parts.extend(["", "## 历史备注", ""])
            parts.extend(comment_lines[-15:])  # 最多保留最近 15 条备注控制体积

    if user_notes.strip():
        parts.extend(["", "## 用户本轮补充与纠偏（高优先级）", "", user_notes.strip()])

    return title, "\n".join(parts) + "\n"


_ZENTAO_IMG_PLACEHOLDER_RE = re.compile(r"\[图片:\s*([^\]]+?)\s*\]")
_ZENTAO_IMG_EXTS = {".png", ".jpg", ".jpeg", ".gif", ".webp"}
_ZENTAO_FILE_TAIL_RE = re.compile(
    r"(?:file-read-)?([A-Za-z0-9_-]+\.(?:png|jpe?g|gif|webp))$",
    re.IGNORECASE,
)


def _collect_zentao_image_dirs(zentao_api_script: str = "") -> List[Path]:
    dirs: List[Path] = []
    if zentao_api_script:
        try:
            cand = (Path(zentao_api_script).expanduser().resolve().parent.parent / "images").resolve()
            if cand.is_dir():
                dirs.append(cand)
        except Exception:
            pass
    default_dir = Path("/home/epean/code/epean/epean-skills/skills/zentao-ops/images")
    try:
        if default_dir.is_dir():
            resolved = default_dir.resolve()
            if resolved not in dirs:
                dirs.append(resolved)
    except Exception:
        pass
    return dirs


def _resolve_local_zentao_image(
    raw_ref: str,
    *,
    allowed_dirs: List[Path],
    workspace_dir: Path,
) -> Optional[Path]:
    ref = (raw_ref or "").strip().strip("{}").strip()
    if not ref or ref.startswith(("http://", "https://", "data:")):
        return None

    ws_resolved = workspace_dir.resolve()
    if ref.startswith("/"):
        p = Path(ref)
        if p.suffix.lower() in _ZENTAO_IMG_EXTS:
            try:
                resolved = p.resolve()
            except Exception:
                resolved = None
            if resolved is not None and resolved.is_file():
                in_allowed = any(
                    resolved.parent == d or d in resolved.parents for d in allowed_dirs
                )
                is_zentao_ops_img = (
                    resolved.parent.name == "images"
                    and resolved.parent.parent.name == "zentao-ops"
                )
                in_ws = ws_resolved in resolved.parents
                if in_allowed or is_zentao_ops_img or in_ws:
                    return resolved

    m = _ZENTAO_FILE_TAIL_RE.search(ref)
    if m:
        fname = m.group(1)
        for d in allowed_dirs:
            cand = (d / fname).resolve()
            if cand.parent == d and cand.is_file():
                return cand
    return None


def hydrate_zentao_markdown_images(
    markdown_text: str,
    *,
    task_id: int,
    workspace: Any,
    zentao_api_script: str = "",
) -> str:
    """将 zentao.md 中的 `[图片: ...]` 本地禅道截图归档到任务 `evidence/.chat/` 并转为可预览 Markdown 图片。"""
    if not markdown_text or "[图片:" not in markdown_text:
        return markdown_text

    allowed_dirs = _collect_zentao_image_dirs(zentao_api_script)

    def _replace(match: re.Match[str]) -> str:
        raw_ref = match.group(1)
        src_file = _resolve_local_zentao_image(
            raw_ref,
            allowed_dirs=allowed_dirs,
            workspace_dir=workspace.dir,
        )
        if src_file is None:
            return match.group(0)

        safe_base = re.sub(r"[^A-Za-z0-9._-]", "_", src_file.name)
        dest_name = (
            safe_base if safe_base.lower().startswith("zentao-") else f"zentao-{safe_base}"
        )
        dest_path = workspace.chat_uploads_dir / dest_name
        try:
            if (
                not dest_path.is_file()
                or dest_path.stat().st_size != src_file.stat().st_size
            ):
                shutil.copy2(src_file, dest_path)
        except Exception:
            return match.group(0)

        url = f"/api/tasks/{int(task_id)}/attachments/{dest_name}"
        return f"![{dest_name}]({url})\n*(本地图片：`{dest_path}`)*"

    return _ZENTAO_IMG_PLACEHOLDER_RE.sub(_replace, markdown_text)


def infer_project_from_title(
    title: str,
    projects: Optional[Dict[str, Any]] = None,
    default_project: str = "backend-service",
) -> str:
    """根据禅道标题关键词推断默认目标项目（优先读取 config.yaml 中 projects.<name>.title_keywords）。"""
    t = (title or "").lower()
    if projects:
        fallback = default_project
        for pname, pcfg in projects.items():
            kws = getattr(pcfg, "title_keywords", None) or (
                pcfg.get("title_keywords") if isinstance(pcfg, dict) else None
            ) or []
            if kws and any(str(k).lower() in t for k in kws):
                return pname
            if not kws and fallback == default_project:
                fallback = pname
        return next(iter(projects.keys()), fallback) if fallback == default_project else fallback

    if any(k in t for k in ("pda", "dt40", "dt50", "安卓", "android", "mobile")):
        return "mobile-app"
    if any(k in t for k in ("打印插件", "print-agent", "包装录像")):
        return "print-agent"
    if any(k in t for k in ("web", "vue", "新前端")):
        return "web-app"
    return default_project


_ZENTAO_MOD_LOCK = threading.Lock()
_ZENTAO_MOD_CACHE: Dict[str, Any] = {}


def _load_zentao_api_module(script_path: Path):
    key = str(script_path.resolve())
    with _ZENTAO_MOD_LOCK:
        mod = _ZENTAO_MOD_CACHE.get(key)
        if mod is None:
            spec = importlib.util.spec_from_file_location("_mt_zentao_api", str(script_path))
            if spec is None or spec.loader is None:
                raise ZentaoError(f"无法加载禅道脚本模块: {script_path}")
            mod = importlib.util.module_from_spec(spec)
            # 隔离外部 CLI 脚本顶层的 `sys.stdout = io.TextIOWrapper(sys.stdout.buffer, ...)`，
            # 防止其替换进程 stdout 并导致原 stdout 被 GC 关闭（ValueError: I/O operation on closed file）
            orig_stdout = sys.stdout
            sys.stdout = io.TextIOWrapper(io.BytesIO(), encoding="utf-8")
            try:
                spec.loader.exec_module(mod)
            finally:
                sys.stdout = orig_stdout
            _ZENTAO_MOD_CACHE[key] = mod
        for attr in ("ZENTAO_URL", "ZENTAO_ACCOUNT", "ZENTAO_PASSWORD"):
            if os.environ.get(attr):
                setattr(mod, attr, os.environ[attr])
        return mod


def _extract_account(val: Any) -> str:
    if isinstance(val, dict):
        return str(val.get("account") or val.get("realname") or "")
    return str(val or "")


def _normalize_inbox_item(
    raw: Dict[str, Any],
    *,
    item_type: str,
    base_url: str,
    projects: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    zid = str(raw.get("id") or "").strip()
    title = str(raw.get("name") or raw.get("title") or f"禅道 {item_type}-{zid}").strip()
    deadline = str(raw.get("deadline") or "").strip()
    if deadline in ("0000-00-00", "None", "null"):
        deadline = ""
    return {
        "item_type": item_type,
        "zentao_id": zid,
        "title": title,
        "status": str(raw.get("status") or ""),
        "pri": int(raw.get("pri") or 3) if str(raw.get("pri") or "").isdigit() else 3,
        "severity": (
            int(raw["severity"])
            if item_type == "bug" and str(raw.get("severity") or "").isdigit()
            else None
        ),
        "deadline": deadline,
        "opened_by": _extract_account(raw.get("openedBy")),
        "assigned_to": _extract_account(raw.get("assignedTo")),
        "project_name": str(
            raw.get("projectName")
            or raw.get("productName")
            or raw.get("executionName")
            or ""
        ),
        "url": f"{base_url.rstrip('/')}/{item_type}-view-{zid}.html",
        "suggested_project": infer_project_from_title(title, projects=projects),
    }


def _fetch_my_work_pages(base_url: str, sid: str, kind: str) -> List[Dict[str, Any]]:
    """拉取禅道「我的地盘 -> 待处理」指派给我的全部 Task 或 Bug（自动翻页，最多 5 页）。"""
    key = "tasks" if kind == "task" else "bugs"
    all_rows: List[Dict[str, Any]] = []
    seen_ids = set()

    for page_id in range(1, 6):
        if page_id == 1:
            url = f"{base_url}/my-work-{kind}-assignedTo.json?zentaosid={sid}"
        else:
            url = (
                f"{base_url}/my-work-{kind}-assignedTo-id_desc-0-50-{page_id}.json"
                f"?zentaosid={sid}"
            )
        req = urllib.request.Request(url, headers={"Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=20) as resp:
            outer = json.loads(resp.read().decode("utf-8", errors="replace"))
        if not isinstance(outer, dict) or outer.get("status") != "success":
            raise ZentaoError(f"禅道 my-work-{kind} 返回异常: {str(outer)[:200]}")

        raw_data = outer.get("data")
        inner = json.loads(raw_data) if isinstance(raw_data, str) else raw_data
        if not isinstance(inner, dict):
            break

        rows = inner.get(key) or []
        if isinstance(rows, dict):
            rows = list(rows.values())
        for r in rows:
            if not isinstance(r, dict):
                continue
            rid = str(r.get("id") or "")
            if rid and rid not in seen_ids:
                seen_ids.add(rid)
                all_rows.append(r)

        pager = inner.get("pager") or {}
        page_total = int(pager.get("pageTotal") or 1)
        if page_id >= page_total:
            break

    return all_rows


def scan_assigned_to_me(config: AppConfig) -> Dict[str, Any]:
    """扫描当前登录账号名下所有待处理的 Bug 和 Task（零 AI 额度，纯只读查询）。"""
    script = Path(config.paths.zentao_api_script)
    if not script.exists():
        raise ZentaoError(f"未找到 zentao_api.py: {script}")

    env = clean_zentao_env()
    missing = [
        k for k in ("ZENTAO_URL", "ZENTAO_ACCOUNT", "ZENTAO_PASSWORD") if not env.get(k)
    ]
    if missing:
        raise ZentaoError(f"缺少禅道环境变量: {', '.join(missing)}")

    # 同步清理当前进程环境变量供模块读取
    for k in ("ZENTAO_URL", "ZENTAO_ACCOUNT", "ZENTAO_PASSWORD"):
        os.environ[k] = env[k]

    base_url = env["ZENTAO_URL"].rstrip("/")
    account = env["ZENTAO_ACCOUNT"]

    zmod = _load_zentao_api_module(script)
    items: List[Dict[str, Any]] = []

    # 优先使用「我的地盘 -> 待处理」跨项目/跨产品精确拉取
    sid = zmod._get_session_id() if hasattr(zmod, "_get_session_id") else None
    if sid:
        raw_bugs = _fetch_my_work_pages(base_url, sid, "bug")
        raw_tasks = _fetch_my_work_pages(base_url, sid, "task")
        for b in raw_bugs:
            items.append(
                _normalize_inbox_item(b, item_type="bug", base_url=base_url, projects=config.projects)
            )
        for t in raw_tasks:
            items.append(
                _normalize_inbox_item(t, item_type="task", base_url=base_url, projects=config.projects)
            )
    else:
        # 兜底走 REST API
        token = zmod.login()
        req_t = urllib.request.Request(
            f"{base_url}/api.php/v2/executions/{zmod.EXECUTION_ID}/tasks?status=assignedtome&limit=100",
            headers={"Content-Type": "application/json", "Token": token},
        )
        with urllib.request.urlopen(req_t, timeout=20) as resp:
            dt = json.loads(resp.read().decode("utf-8", errors="replace"))
        for t in dt.get("tasks") or []:
            items.append(
                _normalize_inbox_item(t, item_type="task", base_url=base_url, projects=config.projects)
            )

        req_b = urllib.request.Request(
            f"{base_url}/api.php/v1/products/{zmod.PRODUCT_ID}/bugs?status=assigntome&limit=100",
            headers={"Content-Type": "application/json", "Token": token},
        )
        with urllib.request.urlopen(req_b, timeout=20) as resp:
            db = json.loads(resp.read().decode("utf-8", errors="replace"))
        for b in db.get("bugs") or []:
            items.append(
                _normalize_inbox_item(b, item_type="bug", base_url=base_url, projects=config.projects)
            )

    # 排序：Bug 优先，其次按优先级 pri 升序、编号降序（最新在前）
    items.sort(
        key=lambda x: (
            0 if x["item_type"] == "bug" else 1,
            int(x.get("pri") or 9),
            -(int(x["zentao_id"]) if x["zentao_id"].isdigit() else 0),
        )
    )
    bug_cnt = sum(1 for x in items if x["item_type"] == "bug")
    task_cnt = sum(1 for x in items if x["item_type"] == "task")
    return {
        "account": account,
        "total": len(items),
        "bug_count": bug_cnt,
        "task_count": task_cnt,
        "items": items,
    }
