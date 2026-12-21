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


def _run_git(
    repo_path: Path,
    args: List[str],
    timeout: int = 60,
    *,
    no_optional_locks: bool = False,
) -> Tuple[int, str, str]:
    prefix = ["git", "--no-optional-locks"] if no_optional_locks else ["git"]
    proc = subprocess.run(
        [*prefix, "-C", str(repo_path), *args],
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
        p,
        ["-c", "core.quotepath=false", "status", "--porcelain", "-uall"],
        no_optional_locks=True,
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
        p,
        ["-c", "core.quotepath=false", "status", "--porcelain", "-uall"],
        no_optional_locks=True,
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

    def acquire_slots_atomic(
        self,
        *,
        task_id: int,
        projects: List[str],
        preferred_slots: Optional[Dict[str, str]] = None,
    ) -> List[Dict[str, Any]]:
        """为任务原子锁定 1~N 个不同项目的独立仓库槽位。

        - 已由本任务锁定的同项目槽位直接复用，不重复抢锁；
        - 已由本任务锁定但不在本次 `projects` 列表中的多余干净槽位自动切回 base_branch 并释放；
        - 若第 K 个项目锁定失败，立即回滚释放本次新锁的前 K-1 个槽位，不留半锁状态。
        """
        clean_projects: List[str] = []
        for p in projects or []:
            s = str(p or "").strip()
            if s and s not in clean_projects:
                clean_projects.append(s)
        if not clean_projects:
            raise RepoPoolError("未指定任何目标项目，无法分配编码仓库")

        pref_map = dict(preferred_slots or {})
        existing_locked = self.db.list_task_locked_slots(task_id)
        existing_by_proj: Dict[str, Dict[str, Any]] = {}
        for s in existing_locked:
            proj = str(s["project"])
            if proj not in clean_projects:
                live = inspect_repo(s["path"], self.config.git.ignored_untracked)
                if live["exists"] and not live["is_clean"]:
                    raise RepoPoolError(
                        f"此前已绑定的仓库槽位 {s['name']}（{proj}）存在 {len(live['dirty_files'])} 项未提交改动，"
                        f"拒绝在移除项目 {proj} 时自动释放，请先处理本地改动或继续勾选该项目"
                    )
                if live["exists"] and live["is_clean"]:
                    base_br = str(s.get("base_branch") or "master").strip() or "master"
                    if live["branch"] and live["branch"] != base_br:
                        _run_git(Path(s["path"]), ["checkout", base_br])
                self.db.release_repo_slot(s["name"], task_id=task_id)
            elif proj not in existing_by_proj:
                live = inspect_repo(s["path"], self.config.git.ignored_untracked)
                existing_by_proj[proj] = {**s, **live}

        newly_locked_names: List[str] = []
        acquired: List[Dict[str, Any]] = []
        try:
            for proj in clean_projects:
                pref = str(pref_map.get(proj) or "").strip() or None
                if proj in existing_by_proj:
                    cur = existing_by_proj[proj]
                    if not pref or pref == cur["name"]:
                        acquired.append(cur)
                        continue
                    # 指定了同项目的另一个槽位：先安全释放当前干净旧槽位再锁新槽位
                    if cur["exists"] and not cur["is_clean"]:
                        raise RepoPoolError(
                            f"当前槽位 {cur['name']} 存在未提交改动，无法切换到 {pref}"
                        )
                    self.db.release_repo_slot(cur["name"], task_id=task_id)
                chosen = self.acquire_slot(
                    task_id=task_id,
                    project=proj,
                    preferred_slot=pref,
                    allow_dirty_preferred=True,
                )
                newly_locked_names.append(chosen["name"])
                acquired.append(chosen)
        except Exception:
            for sname in newly_locked_names:
                self.db.release_repo_slot(sname, task_id=task_id)
            raise
        return acquired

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

    def checkout_existing_branch(
        self,
        *,
        repo_path: str | Path,
        target_branch: str,
        fetch_remote: bool = True,
    ) -> Dict[str, Any]:
        """在空闲干净槽位上检出已有特性分支（支持远端同名分支拉取跟踪，绝不覆盖未提交改动）。"""
        p = Path(repo_path)
        live = inspect_repo(p, self.config.git.ignored_untracked)
        if not live["exists"]:
            raise RepoPoolError(f"仓库不存在: {p}")
        if live["branch"] == target_branch:
            return {"branch": target_branch, "action": "already_on_branch"}
        if not live["is_clean"]:
            raise RepoPoolError(
                f"仓库 {p.name} 存在未提交改动({len(live['dirty_files'])}项)，拒绝自动切分支"
            )

        rc_rem, out_rem, _ = _run_git(p, ["remote"])
        has_origin = rc_rem == 0 and "origin" in out_rem.splitlines()
        has_remote_ref = False
        if fetch_remote and has_origin:
            rc_f, _, _ = _run_git(p, ["fetch", "origin", target_branch], timeout=120)
            if rc_f == 0:
                rc_rf, _, _ = _run_git(
                    p, ["show-ref", "--verify", f"refs/remotes/origin/{target_branch}"]
                )
                has_remote_ref = rc_rf == 0
        if not has_remote_ref and has_origin:
            rc_rf, _, _ = _run_git(
                p, ["show-ref", "--verify", f"refs/remotes/origin/{target_branch}"]
            )
            has_remote_ref = rc_rf == 0

        rc_loc, _, _ = _run_git(p, ["show-ref", "--verify", f"refs/heads/{target_branch}"])
        has_local_ref = rc_loc == 0

        if has_local_ref:
            rc, out, err = _run_git(p, ["checkout", target_branch])
            if rc != 0:
                raise RepoPoolError(f"切到本地已有分支 {target_branch} 失败: {err or out}")
            if has_remote_ref:
                rc_anc, _, _ = _run_git(
                    p, ["merge-base", "--is-ancestor", "HEAD", f"origin/{target_branch}"]
                )
                if rc_anc == 0:
                    rc_ff, _, _ = _run_git(
                        p, ["merge", "--ff-only", f"origin/{target_branch}"]
                    )
                    if rc_ff == 0:
                        return {
                            "branch": target_branch,
                            "action": "checked_out_local_fast_forwarded",
                        }
            return {"branch": target_branch, "action": "checked_out_local_existing"}

        if has_remote_ref:
            rc, out, err = _run_git(
                p,
                ["checkout", "-b", target_branch, "--track", f"origin/{target_branch}"],
            )
            if rc != 0:
                raise RepoPoolError(
                    f"基于远端 origin/{target_branch} 检出分支失败: {err or out}"
                )
            return {"branch": target_branch, "action": "checked_out_remote_tracking"}

        raise RepoPoolError(
            f"在仓库 {p.name} 的本地与远端 origin 均未找到原特性分支 {target_branch}，无法续接修改代码"
        )

    def unbind_finished_task_on_manual_release(
        self, slot_name: str, task_id: Optional[int]
    ) -> None:
        """人工释放槽位时，若原占用任务已处于 DELIVERED/CANCELLED 终态，同步清理其槽位引用。"""
        if not task_id:
            return
        task = self.db.get_task(int(task_id))
        if not task:
            return
        if task.get("status") in ("DELIVERED", "CANCELLED"):
            extra = dict(task.get("extra_context") or {})
            remaining = [r for r in self.db.list_task_locked_slots(int(task_id)) if r["name"] != slot_name]
            released_list = list(extra.get("released_repo_slots") or [])
            if slot_name not in released_list:
                released_list.append(slot_name)
            extra["released_repo_slots"] = released_list
            if task.get("repo_slot") == slot_name:
                extra["released_repo_slot"] = slot_name
                next_primary = remaining[0]["name"] if remaining else None
                self.db.update_task(int(task_id), repo_slot=next_primary, extra_context=extra)
            else:
                self.db.update_task(int(task_id), extra_context=extra)

    def auto_release_completed_task_slot(
        self,
        task_id: int,
        *,
        is_task_running: bool = False,
        reason: str = "关联 MR 已全部完结，自动释放仓库槽位",
        checkout_base: bool = True,
    ) -> Tuple[bool, str, str]:
        """当已交付任务的所有追踪 MR 已合并/关闭时，安全自动释放该任务锁定的全部仓库槽位。

        返回 (released, slot_names_csv, detail_msg)：
        - 仅在任务未运行、且本地工作区无未提交改动(is_clean)时自动切回 base_branch 并释放；
        - 若某槽位存在未提交改动，拒绝自动释放该槽位以保护本地工作现场。
        """
        task = self.db.get_task(int(task_id))
        if not task:
            return False, "", "任务不存在"
        locked_rows = self.db.list_task_locked_slots(int(task_id))
        primary_slot = str(task.get("repo_slot") or "").strip()
        if not locked_rows and not primary_slot:
            return False, "", "当前未占用仓库槽位"
        if is_task_running:
            return False, primary_slot, "任务仍在运行中，暂不自动释放"

        if not locked_rows and primary_slot:
            s_row = self.db.get_repo_slot(primary_slot)
            if s_row and s_row.get("lock_task_id") == int(task_id):
                locked_rows = [s_row]

        released_names: List[str] = []
        dirty_notes: List[str] = []
        for slot_row in locked_rows:
            sname = slot_row["name"]
            live = inspect_repo(slot_row["path"], self.config.git.ignored_untracked)
            if live["exists"] and not live["is_clean"]:
                dirty_notes.append(f"{sname}(dirty={len(live['dirty_files'])})")
                continue
            if checkout_base and live["exists"] and live["is_clean"]:
                base_br = str(slot_row.get("base_branch") or "master").strip() or "master"
                if live["branch"] and live["branch"] != base_br:
                    _run_git(Path(slot_row["path"]), ["checkout", base_br])
            self.db.release_repo_slot(sname, task_id=int(task_id))
            released_names.append(sname)

        if dirty_notes and not released_names:
            return (
                False,
                ", ".join(r["name"] for r in locked_rows),
                f"检测到未提交改动（{', '.join(dirty_notes)}），为保护现场暂未自动释放",
            )

        remaining_rows = self.db.list_task_locked_slots(int(task_id))
        if task.get("status") in ("DELIVERED", "CANCELLED"):
            extra = dict(task.get("extra_context") or {})
            rel_all = list(extra.get("released_repo_slots") or [])
            for rn in released_names or ([primary_slot] if primary_slot and not remaining_rows else []):
                if rn and rn not in rel_all:
                    rel_all.append(rn)
            if rel_all:
                extra["released_repo_slot"] = rel_all[0]
                extra["released_repo_slots"] = rel_all
            next_slot = remaining_rows[0]["name"] if remaining_rows else None
            self.db.update_task(int(task_id), repo_slot=next_slot, extra_context=extra)

        joined_names = ", ".join(released_names) if released_names else primary_slot
        self.db.add_event(
            int(task_id),
            "REPO_AUTO_RELEASED",
            f"{reason}：{joined_names}",
            {"slot": joined_names, "slots": released_names},
        )
        if dirty_notes:
            return (
                True,
                joined_names,
                f"已释放 {joined_names}；保留存在未提交改动的槽位：{', '.join(dirty_notes)}",
            )
        return True, joined_names, f"仓库槽位 {joined_names} 已自动释放归池"
