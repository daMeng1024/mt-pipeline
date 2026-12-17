"""独立仓库池管理：替代 git worktree，按项目安全分配/释放独立本地仓库。"""

from __future__ import annotations

import re
import subprocess
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from mt_pipeline.config import AppConfig
from mt_pipeline.db import Database


class RepoPoolError(RuntimeError):
    pass


def _run_git(repo_path: Path, args: List[str], timeout: int = 60) -> Tuple[int, str, str]:
    proc = subprocess.run(
        ["git", "-C", str(repo_path), *args],
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    return proc.returncode, proc.stdout, proc.stderr


def _parse_porcelain_path(line: str) -> str:
    # porcelain v1: XY <path> or XY <old> -> <new>
    raw = line[3:].strip()
    if " -> " in raw:
        raw = raw.split(" -> ", 1)[1].strip()
    return raw.strip('"')


def _is_ignored_untracked(status_xy: str, rel_path: str, ignored: List[str]) -> bool:
    if status_xy != "??":
        return False
    norm = rel_path.rstrip("/")
    parts = norm.split("/")
    for pat in ignored:
        p = pat.rstrip("/")
        if norm == p or norm.startswith(p + "/"):
            return True
        # 若配置为目录型（以 / 结尾），同时忽略任意子模块下的同名工具目录（如 sub/.agents/）
        if pat.endswith("/") and p in parts:
            return True
    return False


def inspect_repo(repo_path: str | Path, ignored_untracked: List[str]) -> Dict[str, Any]:
    p = Path(repo_path)
    if not (p / ".git").exists():
        return {
            "exists": False,
            "branch": "",
            "head_sha": "",
            "dirty_files": [],
            "ignored_dirty_files": [],
            "is_clean": False,
        }

    rc_b, out_b, _ = _run_git(p, ["rev-parse", "--abbrev-ref", "HEAD"])
    rc_s, out_s, _ = _run_git(p, ["rev-parse", "--short", "HEAD"])
    rc_st, out_st, _ = _run_git(
        p, ["-c", "core.quotepath=false", "status", "--porcelain", "-uall"]
    )

    dirty_files: List[str] = []
    ignored_files: List[str] = []
    if rc_st == 0:
        for line in out_st.splitlines():
            if len(line) < 4:
                continue
            xy = line[:2]
            rel = _parse_porcelain_path(line)
            if _is_ignored_untracked(xy, rel, ignored_untracked):
                ignored_files.append(rel)
            else:
                dirty_files.append(f"{xy} {rel}")

    return {
        "exists": True,
        "branch": out_b.strip() if rc_b == 0 else "",
        "head_sha": out_s.strip() if rc_s == 0 else "",
        "dirty_files": dirty_files,
        "ignored_dirty_files": ignored_files,
        "is_clean": len(dirty_files) == 0,
    }


def list_changed_relative_paths(
    repo_path: str | Path, ignored_untracked: List[str]
) -> List[Dict[str, str]]:
    """返回可供提交勾选的文件列表（排除已知本地忽略文件，展开目录且禁止中文八进制转义）。"""
    p = Path(repo_path)
    rc, out, _ = _run_git(
        p, ["-c", "core.quotepath=false", "status", "--porcelain", "-uall"]
    )
    if rc != 0:
        return []
    result: List[Dict[str, str]] = []
    for line in out.splitlines():
        if len(line) < 4:
            continue
        xy = line[:2]
        rel = _parse_porcelain_path(line)
        if _is_ignored_untracked(xy, rel, ignored_untracked):
            continue
        result.append({"status": xy.strip() or "M", "path": rel})
    return result


def build_branch_name(
    *,
    author: str,
    item_type: str,
    zentao_id: str,
    title: str,
) -> str:
    prefix = "hotfix" if item_type == "bug" else "feature"
    kind = "bug" if item_type == "bug" else "task"
    clean = re.sub(r"[^\w\u4e00-\u9fff-]+", "-", (title or "").strip())
    clean = re.sub(r"-{2,}", "-", clean).strip("-_")
    clean = clean[:24].rstrip("-_")
    if clean:
        return f"{prefix}/{author}/{kind}-{zentao_id}-{clean}"
    return f"{prefix}/{author}/{kind}-{zentao_id}"


class RepoPoolManager:
    def __init__(self, config: AppConfig, db: Database) -> None:
        self.config = config
        self.db = db

    def list_slots_with_live_status(self) -> List[Dict[str, Any]]:
        slots = self.db.list_repo_slots()
        ignored = self.config.git.ignored_untracked
        enriched: List[Dict[str, Any]] = []
        for s in slots:
            live = inspect_repo(s["path"], ignored)
            enriched.append({**s, **live})
        return enriched

    def acquire_slot(
        self,
        *,
        task_id: int,
        project: str,
        preferred_slot: Optional[str] = None,
        allow_dirty_preferred: bool = True,
    ) -> Dict[str, Any]:
        """为任务分配并锁定一个独立仓库槽位，绝不修改或清理未提交代码。"""
        slots = self.list_slots_with_live_status()

        if preferred_slot:
            match = next((s for s in slots if s["name"] == preferred_slot), None)
            if not match:
                raise RepoPoolError(f"仓库池中不存在槽位: {preferred_slot}")
            if not match["exists"]:
                raise RepoPoolError(f"槽位路径不存在或不是 git 仓库: {match['path']}")
            if match["lock_task_id"] not in (None, task_id):
                raise RepoPoolError(
                    f"槽位 {preferred_slot} 已被任务 #{match['lock_task_id']} 占用"
                )
            if not match["is_clean"] and not allow_dirty_preferred:
                raise RepoPoolError(
                    f"槽位 {preferred_slot} 存在未提交改动({len(match['dirty_files'])}项)，已拒绝覆盖"
                )
            if not self.db.lock_repo_slot(match["name"], task_id):
                raise RepoPoolError(f"锁定槽位 {preferred_slot} 失败（并发冲突）")
            return match

        # 自动挑选：同项目 + 未锁定 + 存在 + 工作区干净
        candidates = [
            s
            for s in slots
            if s["project"] == project
            and s["exists"]
            and s["lock_task_id"] is None
            and not (Path(s["path"]) / ".git" / "mt_conflict_heal.lock").exists()
        ]
        if not candidates:
            raise RepoPoolError(
                f"项目 {project} 当前没有空闲的仓库槽位（请先释放已完成任务，或在录单时手动指定槽位）"
            )

        clean_candidates = [s for s in candidates if s["is_clean"]]
        if not clean_candidates:
            summary = ", ".join(
                f"{s['name']}(dirty={len(s['dirty_files'])}, branch={s['branch']})"
                for s in candidates
            )
            raise RepoPoolError(
                f"项目 {project} 空闲槽位均存在未提交改动，为保护你的工作现场未自动接管：{summary}。"
                "请在录单时手动指定槽位，或先处理本地未提交文件。"
            )

        # 优先选已经在 master/base_branch 上的干净仓库
        clean_candidates.sort(
            key=lambda s: (0 if s["branch"] == s["base_branch"] else 1, s["name"])
        )
        chosen = clean_candidates[0]
        if not self.db.lock_repo_slot(chosen["name"], task_id):
            raise RepoPoolError(f"锁定槽位 {chosen['name']} 失败，请重试")
        return chosen

    def prepare_branch(
        self,
        *,
        repo_path: str | Path,
        base_branch: str,
        target_branch: str,
        use_existing_branch: bool = False,
        fetch_remote: bool = True,
    ) -> Dict[str, Any]:
        """按分支纪律切分支：默认从最新 origin/<base_branch> 新建，绝不自动 stash/reset。"""
        p = Path(repo_path)
        live = inspect_repo(p, self.config.git.ignored_untracked)
        if not live["exists"]:
            raise RepoPoolError(f"仓库不存在: {p}")

        if use_existing_branch:
            if live["branch"] == target_branch:
                return {"branch": target_branch, "action": "already_on_branch"}
            rc, out, err = _run_git(p, ["checkout", target_branch])
            if rc != 0:
                raise RepoPoolError(f"切到已有分支 {target_branch} 失败: {err or out}")
            return {"branch": target_branch, "action": "checked_out_existing"}

        # 若已经在目标分支上，直接复用
        if live["branch"] == target_branch:
            return {"branch": target_branch, "action": "already_on_branch"}

        # 检查是否存在已跟踪的未提交改动，避免切分支覆盖用户代码
        if not live["is_clean"]:
            raise RepoPoolError(
                f"仓库 {p.name} 存在未提交改动({len(live['dirty_files'])}项)，拒绝自动切分支"
            )

        # 如果本地已有同名分支，直接切过去
        rc_ex, _, _ = _run_git(p, ["show-ref", "--verify", f"refs/heads/{target_branch}"])
        if rc_ex == 0:
            rc, out, err = _run_git(p, ["checkout", target_branch])
            if rc != 0:
                raise RepoPoolError(f"切到本地已有分支 {target_branch} 失败: {err or out}")
            return {"branch": target_branch, "action": "checked_out_local_existing"}

        # 拉取最新 origin/<base_branch>（如果配置了 origin）
        start_point = base_branch
        rc_rem, out_rem, _ = _run_git(p, ["remote"])
        has_origin = rc_rem == 0 and "origin" in out_rem.splitlines()
        if fetch_remote and has_origin:
            rc_f, out_f, err_f = _run_git(p, ["fetch", "origin", base_branch], timeout=120)
            if rc_f == 0:
                rc_ref, _, _ = _run_git(
                    p, ["show-ref", "--verify", f"refs/remotes/origin/{base_branch}"]
                )
                if rc_ref == 0:
                    start_point = f"origin/{base_branch}"
            else:
                # 若本地已有 origin/<base_branch>，仍可兜底，否则报错提示网络/权限问题
                rc_ref, _, _ = _run_git(
                    p, ["show-ref", "--verify", f"refs/remotes/origin/{base_branch}"]
                )
                if rc_ref != 0:
                    raise RepoPoolError(f"git fetch origin {base_branch} 失败: {err_f or out_f}")

        # 直接从 start_point 建分支，绕过本地旧 master 跟踪 CLAUDE.md 导致的 checkout 冲突
        rc, out, err = _run_git(p, ["checkout", "-b", target_branch, start_point])
        if rc != 0:
            raise RepoPoolError(
                f"基于 {start_point} 创建分支 {target_branch} 失败: {err or out}"
            )
        return {"branch": target_branch, "action": f"created_from_{start_point}"}
