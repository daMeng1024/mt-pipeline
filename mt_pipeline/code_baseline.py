"""分析基线：分析前把参考仓更新到最新，编码前只核对方案涉及的文件有没有变。"""

from __future__ import annotations

import contextlib
import subprocess
import threading
from collections import Counter
from pathlib import Path
from typing import Any, Dict, Iterator, List

from mt_pipeline.gates import extract_mentioned_files
from mt_pipeline.repo_pool import _run_git, inspect_repo

# 审批请求也会等待拉取，不能沿用建分支的 120 秒
_FETCH_TIMEOUT_SEC = 45
# 提示里最多列出的文件数，其余只写总数
_SHOWN_FILES = 5


def fetch_base(repo: Path, base: str) -> bool:
    """拉取最新主干。没有远端、超时或失败时返回 False，由调用方按本地代码继续。"""
    try:
        return _run_git(repo, ["fetch", "-q", "origin", base], timeout=_FETCH_TIMEOUT_SEC)[0] == 0
    except (OSError, subprocess.SubprocessError):
        return False


def plan_drift(repo: Path, baseline: str, target: str, plan_md: str) -> List[str]:
    """从分析基线到目标提交，方案涉及的文件里有哪些变了。无关文件变化返回空列表。

    按文件名比对，因为方案常省略模块前缀。同名文件会多报，但不会漏报。
    方案没写文件或提交无法比较时抛错，不能当成没有变化。
    """
    rc, out, err = _run_git(repo, ["rev-parse", "--verify", f"{target}^{{commit}}"])
    if rc == 0 and out.strip() == baseline:
        return []
    if rc == 0:
        rc, out, err = _run_git(
            repo, ["-c", "core.quotepath=false", "diff", "--name-only", "--no-renames", baseline, target, "--"])
    if rc != 0:
        raise ValueError(f"无法核对分析后的代码变化，请更新方案后重新批准：{err.strip()[-200:]}")
    planned = {Path(f).name.lower() for f in extract_mentioned_files(plan_md)}
    if not planned:
        raise ValueError("分析后代码有更新，方案没有写明涉及的文件，无法判断影响。请更新方案后重新批准")
    return [f for f in out.splitlines() if Path(f).name.lower() in planned]


def drift_error(files: List[str]) -> str:
    shown = "、".join(files[:_SHOWN_FILES]) + (f" 等 {len(files)} 个" if len(files) > _SHOWN_FILES else "")
    return f"分析后主干改动了方案涉及的文件：{shown}。请更新方案后重新批准"


def check_upstream(repo: Path, base: str, baseline: str, plan_md: str) -> None:
    """批准前拉取主干核对，避免锁了仓库、切完分支才发现要重新分析。拉取失败时留给编码前核对。"""
    if not fetch_base(repo, base):
        return
    # 只看主干新增的改动。基线可能是本任务自己的分支，不能把自己的改动算进去。
    rc, fork, _ = _run_git(repo, ["merge-base", baseline, f"origin/{base}"])
    if rc == 0 and (files := plan_drift(repo, fork.strip(), f"origin/{base}", plan_md)):
        raise ValueError(drift_error(files))


class ReferenceRepos:
    """记录哪些任务正在只读分析同一个参考仓，有人在读时不更新，避免分析中途代码变化。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._users: Counter[str] = Counter()

    @contextlib.contextmanager
    def reading(self, repo: Path, slot: Dict[str, Any], *, update: bool, ignored: List[str]) -> Iterator[str]:
        """占用期间参考仓不会被其他 OpenSpec 分析更新。返回本次更新的说明，没有动作时为空串。"""
        key = str(repo.resolve())
        with self._lock:
            note = ""
            if update:
                note = "其他任务正在读取参考仓，本次按现有代码分析" if self._users[key] else _fast_forward(
                    repo, str(slot.get("base_branch") or "master"), ignored)
            self._users[key] += 1
        try:
            yield note
        finally:
            with self._lock:
                self._users[key] -= 1


def _fast_forward(repo: Path, base: str, ignored: List[str]) -> str:
    """只快进停在主干上的干净仓库，不切分支、不丢弃本地提交或改动。"""
    live = inspect_repo(repo, ignored)
    if live["branch"] != base or not live["is_clean"] or "origin" not in _run_git(repo, ["remote"])[1].split():
        return ""
    if not fetch_base(repo, base):
        return f"拉取最新 {base} 失败，本次按本地代码分析，编码前会再核对"
    behind = _run_git(repo, ["rev-list", "--count", f"HEAD..origin/{base}"])[1].strip()
    if behind in ("", "0"):
        return ""
    rc, out, err = _run_git(repo, ["merge", "-q", "--ff-only", f"origin/{base}"], timeout=120)
    if rc != 0:
        return f"参考仓无法快进到最新 {base}，本次按本地代码分析：{(err or out).strip()[-200:]}"
    return f"参考仓已更新到最新 {base}，补齐 {behind} 个提交"
