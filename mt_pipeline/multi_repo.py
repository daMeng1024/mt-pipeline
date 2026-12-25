"""多仓库协同与只读阶段免独占锁辅助模块：
- 只读阶段（1.INTAKE -> 2.CLARIFY -> 3.ANALYZE）挑选本地只读参考仓而不抢占独占锁；
- 从禅道标题/正文初判项目、从 plan.md 解析 AI 核实后的 TARGET_PROJECTS（支持 1~N 个不同项目）；
- 管理 extra_context 中的 target_projects 与 bound_repos，100% 向下兼容单仓旧任务；
- 多仓变更文件键编码/解码（单仓无前缀兼容，多仓 `slot::rel_path`）与合并禅道备注变量组装。
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from mt_pipeline.config import AppConfig
from mt_pipeline.local_tests import local_only_reason

_TARGET_PROJECTS_LINE_RE = re.compile(
    r"(?im)^\s*(?:[-*>]\s*)?(?:\*\*)?TARGET_PROJECTS(?:\*\*)?\s*[:：]\s*(.+)$"
)
_IMG_LINE_NOISE_RE = re.compile(r"!\[[^\]]*\]\([^)]+\)|\[图片:[^\]]+\]")


def known_project_names(config: AppConfig) -> List[str]:
    """按配置顺序返回所有已知项目标识（合并 config.projects 与 config.repo_pool）。"""
    out: List[str] = []
    for name in list(config.projects.keys()) + [r.project for r in config.repo_pool]:
        s = str(name or "").strip()
        if s and s not in out:
            out.append(s)
    return out


def normalize_project_list(
    candidates: Optional[List[str]],
    known_projects: Optional[List[str]] = None,
    fallback_project: str = "",
) -> List[str]:
    """清洗项目名列表（去重保序，若提供 known_projects 则校验并按大小写纠正）。"""
    known = list(known_projects or [])
    lower_map = {k.lower(): k for k in known}
    result: List[str] = []
    for raw in candidates or []:
        tok = str(raw or "").strip().strip("`'\"[]()（）")
        if not tok:
            continue
        if known:
            canonical = lower_map.get(tok.lower())
            if not canonical:
                continue
        else:
            canonical = tok
        if canonical not in result:
            result.append(canonical)
    if not result and fallback_project:
        fb = lower_map.get(fallback_project.lower(), fallback_project) if known else fallback_project
        if fb:
            result.append(fb)
    return result


def infer_projects_from_text(
    title: str,
    body: str = "",
    *,
    projects: Optional[Dict[str, Any]] = None,
    default_project: str = "trade_cloud",
) -> List[str]:
    """结合禅道标题与正文初判涉及的目标项目列表（第一项为主项目，供只读分析起步）。"""
    t_low = (title or "").lower()
    clean_body = _IMG_LINE_NOISE_RE.sub(" ", body or "")[:3000].lower()
    combined = f"{t_low}\n{clean_body}"

    known: List[str] = list(projects.keys()) if projects else []
    fallback = default_project
    if projects:
        for pname, pcfg in projects.items():
            kws = (
                getattr(pcfg, "title_keywords", None)
                or (pcfg.get("title_keywords") if isinstance(pcfg, dict) else None)
                or []
            )
            if not kws:
                fallback = pname
                break
        else:
            if known and fallback not in projects:
                fallback = known[0]

    matched_title: List[str] = []
    matched_body: List[str] = []

    if projects:
        for pname, pcfg in projects.items():
            kws = (
                getattr(pcfg, "title_keywords", None)
                or (pcfg.get("title_keywords") if isinstance(pcfg, dict) else None)
                or []
            )
            if not kws:
                continue
            low_kws = [str(k).lower() for k in kws if str(k).strip()]
            if any(k in t_low for k in low_kws):
                matched_title.append(pname)
            elif any(k in clean_body for k in low_kws):
                matched_body.append(pname)
    else:
        builtin_rules = [
            ("mobile-app", ("pda", "dt40", "dt50", "安卓", "android", "mobile")),
            ("print-agent", ("打印插件", "print-agent", "包装录像")),
            ("web-app", ("web", "vue", "新前端")),
        ]
        for pname, kws in builtin_rules:
            if any(k in t_low for k in kws):
                matched_title.append(pname)
            elif any(k in clean_body for k in kws):
                matched_body.append(pname)

    ordered: List[str] = []
    for p in matched_title + matched_body:
        if p not in ordered:
            ordered.append(p)

    # 若命中了端侧/前端项目，同时题面明确提到后端接口/爬虫/定时任务/数据库表，则把主后端项目一并加入初判参考
    backend_hints = ("接口", "后端", "爬虫", "定时任务", "xxl", "feign", "lms", "trade_cloud", "导出模板")
    if ordered and fallback and fallback not in ordered:
        if any(h in combined for h in backend_hints):
            ordered.append(fallback)

    if not ordered:
        ordered = [fallback]
    return ordered


def resolve_readonly_reference_repos(
    config: AppConfig,
    slots_live: List[Dict[str, Any]],
    primary_project: str,
) -> Tuple[Optional[Dict[str, Any]], Dict[str, Dict[str, Any]]]:
    """为各项目挑选最佳本地只读参考槽位（不加锁；即使全部槽位已锁或有 dirty 也不阻塞只读分析）。"""
    by_proj: Dict[str, List[Dict[str, Any]]] = {}
    all_existing: List[Dict[str, Any]] = []
    for s in slots_live:
        if not s.get("exists"):
            continue
        all_existing.append(s)
        by_proj.setdefault(str(s.get("project") or ""), []).append(s)

    def _rank(slot: Dict[str, Any]) -> Tuple[int, str]:
        on_base = slot.get("branch") == slot.get("base_branch")
        clean = bool(slot.get("is_clean"))
        unlocked = slot.get("lock_task_id") is None
        if on_base and clean and unlocked:
            tier = 0
        elif on_base and clean:
            tier = 1
        elif on_base:
            tier = 2
        elif clean:
            tier = 3
        else:
            tier = 4
        return (tier, str(slot.get("name") or ""))

    best_by_proj: Dict[str, Dict[str, Any]] = {}
    for proj, items in by_proj.items():
        best_by_proj[proj] = sorted(items, key=_rank)[0]

    primary_slot = best_by_proj.get(primary_project)
    if primary_slot is None and all_existing:
        primary_slot = sorted(all_existing, key=_rank)[0]
    return primary_slot, best_by_proj


def parse_target_projects_from_plan(
    plan_md: str,
    known_projects: List[str],
    fallback: Optional[List[str]] = None,
) -> List[str]:
    """从 plan.md 提取结构化 `TARGET_PROJECTS: proj1, proj2`；未命中时平滑回退到 fallback。"""
    fb = normalize_project_list(fallback, known_projects)
    text = (plan_md or "").strip()
    if not text:
        return fb

    matches = _TARGET_PROJECTS_LINE_RE.findall(text)
    if matches:
        raw_rhs = matches[-1].strip()
        # 去掉行尾括号注释，如 `trade_cloud, trade-web（前后端联改）`
        raw_rhs = re.sub(r"（[^）]*）|\([^)]*\)", " ", raw_rhs)
        tokens = [tok for tok in re.split(r"[,，、;/|+\s]+", raw_rhs) if tok.strip()]
        parsed = normalize_project_list(tokens, known_projects)
        if parsed:
            return parsed
    return fb


def get_task_target_projects(
    task: Dict[str, Any], known_projects: Optional[List[str]] = None
) -> List[str]:
    """读取任务当前计划修改的目标项目列表（兼容旧单回退 tasks.project）。"""
    extra = task.get("extra_context") or {}
    raw_list = extra.get("target_projects")
    primary = str(task.get("project") or "").strip()
    if isinstance(raw_list, list) and raw_list:
        norm = normalize_project_list(raw_list, known_projects, fallback_project=primary)
        if norm:
            return norm
    return normalize_project_list([primary] if primary else [], known_projects)


def get_task_bound_repos(task: Dict[str, Any]) -> List[Dict[str, str]]:
    """读取任务已正式锁定用于编码/构建/交付的仓库列表。

    - 多仓或新单：读取 `extra_context.bound_repos`；
    - 存量单仓任务：若无 `bound_repos` 但 `task.repo_slot` 与 `task.repo_path` 非空，自动包装返回；
    - 只读免锁阶段（`repo_slot` 为空且无 `bound_repos`）：返回 `[]`。
    """
    extra = task.get("extra_context") or {}
    raw_bound = extra.get("bound_repos")
    out: List[Dict[str, str]] = []
    if isinstance(raw_bound, list):
        for item in raw_bound:
            if not isinstance(item, dict):
                continue
            slot = str(item.get("repo_slot") or "").strip()
            rpath = str(item.get("repo_path") or "").strip()
            proj = str(item.get("project") or task.get("project") or "").strip()
            br = str(item.get("branch_name") or task.get("branch_name") or "").strip()
            if slot and rpath:
                out.append(
                    {
                        "project": proj,
                        "repo_slot": slot,
                        "repo_path": rpath,
                        "branch_name": br,
                    }
                )
    if out:
        return out

    legacy_slot = str(task.get("repo_slot") or "").strip()
    legacy_path = str(task.get("repo_path") or "").strip()
    if legacy_slot and legacy_path:
        return [
            {
                "project": str(task.get("project") or "").strip(),
                "repo_slot": legacy_slot,
                "repo_path": legacy_path,
                "branch_name": str(task.get("branch_name") or "").strip(),
            }
        ]
    return []


def encode_repo_file_key(repo_slot: str, rel_path: str, *, is_multi: bool) -> str:
    """单仓保持原相对路径（零兼容风险）；多仓编码为 `slot::rel_path`。"""
    clean_rel = rel_path.strip()
    if not is_multi:
        return clean_rel
    return f"{repo_slot}::{clean_rel}"


def collect_task_changed_files(
    task: Dict[str, Any], ignored_untracked: List[str]
) -> List[Dict[str, str]]:
    """汇总任务所有已绑定仓库（或当前单仓）的未提交变更文件。

    单仓时 `path` 保持纯相对路径；多仓时 `path` 为 `repo_slot::rel_path`，并附带 `repo_slot` / `project` / `rel_path`。
    本地临时测试另带 `lock_reason`，只展示，不能提交。
    """
    from mt_pipeline.repo_pool import list_changed_relative_paths

    bound = get_task_bound_repos(task)
    if not bound:
        rpath = str(task.get("repo_path") or "").strip()
        rslot = str(task.get("repo_slot") or "").strip()
        if rslot and rpath and Path(rpath).exists():
            bound = [
                {
                    "project": str(task.get("project") or ""),
                    "repo_slot": rslot,
                    "repo_path": rpath,
                    "branch_name": str(task.get("branch_name") or ""),
                }
            ]
        else:
            return []

    is_multi = len(bound) > 1
    merged: List[Dict[str, str]] = []
    for b in bound:
        rp = Path(b["repo_path"])
        if not rp.exists():
            continue
        for f in list_changed_relative_paths(rp, ignored_untracked):
            rel = f["path"]
            row = {
                "status": f["status"],
                "path": encode_repo_file_key(b["repo_slot"], rel, is_multi=is_multi),
                "rel_path": rel,
                "repo_slot": b["repo_slot"],
                "project": b["project"],
            }
            if reason := local_only_reason(rp, f["status"], rel):
                row["lock_reason"] = reason
            merged.append(row)
    return merged


def format_task_repos_display(task: Dict[str, Any]) -> str:
    """生成用于通知卡片和钉钉状态的紧凑仓库展示文案。"""
    bound = get_task_bound_repos(task)
    if bound:
        if len(bound) == 1:
            return f"{bound[0]['project']} / {bound[0]['repo_slot']}"
        return " + ".join(f"{b['project']}({b['repo_slot']})" for b in bound)
    targets = get_task_target_projects(task)
    extra = task.get("extra_context") or {}
    ref_slot = str(extra.get("readonly_ref_slot") or "").strip()
    proj_txt = " + ".join(targets) if targets else str(task.get("project") or "-")
    if ref_slot:
        return f"{proj_txt}（只读参考:{ref_slot} · 待编码锁仓）"
    return f"{proj_txt}（待编码锁仓）"


def group_selected_files_by_repo(
    bound_repos: List[Dict[str, str]], selected_files: List[str]
) -> Dict[str, List[str]]:
    """将闸门 B 勾选的文件列表按 `repo_slot` 拆分回各仓库的相对路径列表。"""
    grouped: Dict[str, List[str]] = {r["repo_slot"]: [] for r in bound_repos}
    if not bound_repos:
        return grouped

    if len(bound_repos) == 1:
        only_slot = bound_repos[0]["repo_slot"]
        for raw in selected_files or []:
            s = str(raw or "").strip()
            if not s:
                continue
            if "::" in s:
                prefix, rest = s.split("::", 1)
                if prefix in (only_slot, bound_repos[0]["project"]):
                    s = rest.strip()
            if s and s not in grouped[only_slot]:
                grouped[only_slot].append(s)
        return grouped

    slot_map = {r["repo_slot"]: r for r in bound_repos}
    proj_to_slot: Dict[str, str] = {}
    for r in bound_repos:
        proj_to_slot.setdefault(r["project"], r["repo_slot"])

    for raw in selected_files or []:
        s = str(raw or "").strip()
        if not s:
            continue
        target_slot = ""
        rel_path = s
        if "::" in s:
            prefix, rest = s.split("::", 1)
            prefix = prefix.strip()
            rest = rest.strip()
            if prefix in slot_map:
                target_slot = prefix
                rel_path = rest
            elif prefix in proj_to_slot:
                target_slot = proj_to_slot[prefix]
                rel_path = rest

        if not target_slot:
            for r in bound_repos:
                cand = Path(r["repo_path"]) / rel_path
                if cand.exists() or cand.is_symlink():
                    target_slot = r["repo_slot"]
                    break
            if not target_slot:
                target_slot = bound_repos[0]["repo_slot"]

        if rel_path and rel_path not in grouped[target_slot]:
            grouped[target_slot].append(rel_path)

    return grouped


_MR_URL_RE = re.compile(r"https?://[^\s<>\"]+/merge_requests/\d+")


def parse_mr_urls_from_deliver_output(output: str) -> Tuple[str, str]:
    """从 mr-create.sh 标准输出提取 (dev_mr_url, master_mr_url)。"""
    dev_url = ""
    master_url = ""
    for line in (output or "").splitlines():
        urls = _MR_URL_RE.findall(line)
        if not urls:
            continue
        low = line.lower()
        for u in urls:
            if "target=dev" in low or "dev 未新建" in line:
                dev_url = u
            elif "target=master" in low or "master 未新建" in line:
                master_url = u
    # 兜底：若某行输出了 MR URL 但没命中上面标签，按出现顺序兜底
    if not dev_url and not master_url:
        all_urls = _MR_URL_RE.findall(output or "")
        if len(all_urls) == 1:
            master_url = all_urls[0]
        elif len(all_urls) >= 2:
            master_url, dev_url = all_urls[0], all_urls[1]
    return dev_url, master_url


def build_merged_zentao_vars(
    repo_deliveries: List[Dict[str, str]],
) -> Dict[str, str]:
    """将多个仓库的交付结果（commit_sha / branch / dev_mr / master_mr）组装为 zentao-note.py 的 --var 字典。"""
    multi = len(repo_deliveries) > 1
    commits: List[str] = []
    branches: List[str] = []
    dev_mrs: List[str] = []
    master_mrs: List[str] = []

    for item in repo_deliveries:
        proj = item.get("project") or item.get("repo_slot") or "repo"
        sha = (item.get("commit_sha") or "").strip()
        br = (item.get("branch") or "").strip()
        dev_u = (item.get("dev_mr_url") or "").strip()
        mas_u = (item.get("master_mr_url") or "").strip()
        if sha:
            commits.append(f"{proj}@{sha}" if multi else sha)
        if br and br not in branches:
            branches.append(br)
        if dev_u:
            dev_mrs.append(f"{proj}: {dev_u}" if multi else dev_u)
        if mas_u:
            master_mrs.append(f"{proj}: {mas_u}" if multi else mas_u)

    vars_map: Dict[str, str] = {}
    if commits:
        vars_map["COMMIT"] = ", ".join(commits)
    if branches:
        vars_map["BRANCH"] = ", ".join(branches)
    if dev_mrs:
        vars_map["DEV_MR"] = " | ".join(dev_mrs)
    if master_mrs:
        vars_map["MASTER_MR"] = " | ".join(master_mrs)
    return vars_map
