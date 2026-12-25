"""识别只供本地自测、不该随代码提交的新增测试文件，交付时备份后从仓库清理。"""

from __future__ import annotations

import re
import shutil
import subprocess
from pathlib import Path
from typing import List

_TYPE_DECL_RE = re.compile(r"(?m)^\s*(?:(?:public|final|abstract)\s+)*(?:class|interface|enum|record)\s+\w+")
_MARKER_RE = re.compile(r"(?:验证|自测|测试)(?:完成|通过)?后(?:即|须|需)?(?:清理|删除)|临时(?:单测|测试|用例|类)")
_PROBE_NAME_RE = re.compile(r"(?:Local|Live|Probe|Proof)Tests?\.java$")
_MAX_LINES = 150
# trade_cloud 的 AGENTS.md「测试类提交准入」里能由程序确定的几条，只管业务模块
_BUSINESS_DIRS = ("trade-module/", "trade-open/")
_BANNED = (
    (re.compile(r"\borg\.mockito\b|@Mock(?:Bean)?\b"), "使用了 Mockito"),
    (re.compile(r"@(?:SpringBootTest|WebMvcTest|JsonTest|ContextConfiguration)\b"), "启动了 Spring 容器"),
    (re.compile(r"\bReflectionTestUtils\b|\bsetAccessible\(|\.getDeclared(?:Method|Field|Constructor)s?\("), "使用了反射"),
)


def local_only_reason(repo_path: str | Path, status: str, rel_path: str) -> str:
    """返回不能提交的原因，可以提交时返回空字符串。

    只看本次新增的测试文件。既有测试的同步修改和删除不受影响。
    """
    rel = rel_path.replace("\\", "/")
    if status not in ("??", "A", "AM") or "/src/test/" not in f"/{rel}" or not rel.endswith(".java"):
        return ""
    if _PROBE_NAME_RE.search(rel):
        return "本地探针测试"
    try:
        text = (Path(repo_path) / rel).read_text(encoding="utf-8", errors="replace")
    except OSError:
        return ""
    decl = _TYPE_DECL_RE.search(text)
    # 只看类声明之前的说明，方法里的「测试后清理数据」不算
    if _MARKER_RE.search(text[: decl.start()] if decl else text):
        return "注释写明是本地临时测试"
    if not rel.startswith(_BUSINESS_DIRS):
        return ""
    reasons = [label for pattern, label in _BANNED if pattern.search(text)]
    lines = len(text.splitlines())
    if lines > _MAX_LINES:
        reasons.append(f"共 {lines} 行，超过 {_MAX_LINES} 行")
    return f"不符合仓库测试提交规则：{'、'.join(reasons)}" if reasons else ""


def _git(repo: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["git", "-C", str(repo), *args], capture_output=True, text=True, timeout=60)


def clean_local_tests(repo_path: str | Path, rel_paths: List[str], backup_dir: Path) -> None:
    """把临时测试移到任务目录备份，仓库里不再保留。

    先整体检查再动文件。仍被其他文件引用时清掉会编译失败，直接报错，一个都不动。
    """
    repo = Path(repo_path)
    for rel in rel_paths:
        # 已进 HEAD 的文件不是本地临时文件，调用方传错时也不能动
        if _git(repo, "cat-file", "-e", f"HEAD:{rel}").returncode == 0:
            raise RuntimeError(f"{rel} 已经提交过，不能当作临时测试清理")
        name = Path(rel).stem
        found = _git(repo, "grep", "--untracked", "-lwF", "-e", name, "--", "*.java", "*.txt", "*.xml")
        if found.returncode not in (0, 1):
            raise RuntimeError(f"无法确认 {name} 是否被引用：{found.stderr.strip()[:200]}")
        users = [f for f in found.stdout.splitlines() if f not in rel_paths]
        if users:
            raise RuntimeError(f"临时测试 {name} 仍被 {users[0]} 引用，清理后会编译失败，请先处理")
    for rel in rel_paths:
        target = backup_dir / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(repo / rel, target)
        # 已 git add 的也要移出暂存区，否则仍会被一起提交
        if (out := _git(repo, "rm", "--cached", "-q", "--ignore-unmatch", "--", rel)).returncode != 0:
            raise RuntimeError(f"无法把 {rel} 移出暂存区：{out.stderr.strip()[:200]}")
        (repo / rel).unlink()
