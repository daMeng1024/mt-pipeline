"""MR 与禅道交付封装：安全调用可配置的 mr-create.sh 交付脚本。"""

from __future__ import annotations

import os
import subprocess
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from mt_pipeline.config import AppConfig
from mt_pipeline.workspace import TaskWorkspace


class DeliverError(RuntimeError):
    pass


def zentao_note_delivered(step_runs: List[Dict]) -> bool:
    """本单是否已有一次带禅道备注的正式交付执行成功。

    只认 deliver 阶段 SUCCESS、命令带 `--zentao` 且非 `--dry-run` 的记录；
    交付失败（如 git diff --check 拦截）时备注并未写入，不能算“写过”。
    """
    for r in step_runs or []:
        cmd = str(r.get("command") or "")
        if (
            r.get("stage") == "deliver"
            and r.get("status") == "SUCCESS"
            and " --zentao " in f" {cmd} "
            and "--dry-run" not in cmd
        ):
            return True
    return False


def _build_deliver_env(config: Optional[AppConfig] = None) -> Dict[str, str]:
    env = dict(os.environ)
    for k in ("ZENTAO_URL", "ZENTAO_ACCOUNT", "ZENTAO_PASSWORD"):
        if k in env:
            env[k] = env[k].rstrip("\r\n")

    # 避免内网 GitLab / 禅道请求被系统代理拦截（具体主机清单由 config.yaml 的 git.no_proxy_hosts 配置）
    extra_no_proxy = list(
        (config.git.no_proxy_hosts if config else None) or ["127.0.0.1", "localhost"]
    )
    for np_key in ("NO_PROXY", "no_proxy"):
        existing = [x.strip() for x in env.get(np_key, "").split(",") if x.strip()]
        for host in extra_no_proxy:
            if host not in existing:
                existing.append(host)
        env[np_key] = ",".join(existing)
    return env


def run_mr_dry_run(
    config: AppConfig, *, repo_path: str | Path
) -> Tuple[int, str]:
    """只读执行 mr-create.sh --dry-run，返回 (exit_code, output)。"""
    script = Path(config.paths.mr_create_script)
    if not script.exists():
        return 1, f"未找到 mr-create.sh: {script}"

    proc = subprocess.run(
        ["bash", str(script), "--repo", str(repo_path), "--dry-run"],
        capture_output=True,
        text=True,
        env=_build_deliver_env(config),
        timeout=60,
    )
    out = ((proc.stdout or "") + "\n" + (proc.stderr or "")).strip()
    return proc.returncode, out


def stage_selected_files(repo_path: str | Path, files: List[str]) -> Tuple[int, str]:
    """按用户勾选的文件逐个 git add，绝不执行 git add -A。"""
    p = Path(repo_path)
    cleaned = [f.strip() for f in files if f and f.strip()]
    if not cleaned:
        return 0, "未传新暂存文件（保留已有暂存区）"

    # 对 D 盘/CRLF 敏感仓库使用标准 git add -- <paths>
    proc = subprocess.run(
        ["git", "-C", str(p), "add", "--", *cleaned],
        capture_output=True,
        text=True,
        timeout=60,
    )
    out = ((proc.stdout or "") + "\n" + (proc.stderr or "")).strip()
    return proc.returncode, out


def has_staged_or_unpushed_changes(repo_path: str | Path) -> bool:
    p = Path(repo_path)
    rc_idx = subprocess.run(
        ["git", "-C", str(p), "diff", "--cached", "--quiet"],
        capture_output=True,
    ).returncode
    if rc_idx != 0:
        return True
    # 检查是否有已 commit 但未 push 的改动
    proc = subprocess.run(
        ["git", "-C", str(p), "status", "-sb"],
        capture_output=True,
        text=True,
    )
    return "ahead " in (proc.stdout or "")


def execute_mr_deliver(
    config: AppConfig,
    *,
    task: Dict[str, object],
    workspace: TaskWorkspace,
    repo_path: str | Path,
    selected_files: List[str],
    write_zentao_note: bool,
    dry_run_only: bool = False,
) -> Tuple[int, str, str]:
    """执行最终交付：按勾选文件 git add + 调用 mr-create.sh。
    返回 (exit_code, command_display, combined_output)。
    注意：失败绝不自动重试，防止重复写入不可删除的禅道备注。
    """
    script = Path(config.paths.mr_create_script)
    if not script.exists():
        raise DeliverError(f"未找到 mr-create.sh: {script}")

    draft = workspace.read_mr_draft()
    mr_title = str(draft.get("mr_title") or "").strip()
    if not mr_title:
        raise DeliverError("MR 标题为空，请先补全 MR 草稿")
    if not workspace.mr_desc_path.exists() or not workspace.read_text(workspace.mr_desc_path).strip():
        raise DeliverError("MR 描述文件为空，请先补全 MR 草稿")
    if not workspace.mr_commit_path.exists() or not workspace.read_text(workspace.mr_commit_path).strip():
        raise DeliverError("Commit 信息为空，请先补全 MR 草稿")

    if not dry_run_only:
        rc_add, out_add = stage_selected_files(repo_path, selected_files)
        if rc_add != 0:
            raise DeliverError(f"git add 失败: {out_add}")

    cmd = [
        "bash",
        str(script),
        "--repo",
        str(repo_path),
        "--title",
        mr_title,
        "--desc-file",
        str(workspace.mr_desc_path),
        "--commit-msg-file",
        str(workspace.mr_commit_path),
    ]

    if write_zentao_note and workspace.read_text(workspace.zentao_note_path).strip():
        zt_arg = f"{task['item_type']}-{task['zentao_id']}"
        cmd.extend(
            [
                "--zentao",
                zt_arg,
                "--zentao-note-file",
                str(workspace.zentao_note_path),
            ]
        )

    if dry_run_only:
        cmd.append("--dry-run")

    cmd_display = " ".join(cmd)
    proc = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        env=_build_deliver_env(config),
        timeout=180,
    )
    out = ((proc.stdout or "") + "\n" + (proc.stderr or "")).strip()
    workspace.write_text(workspace.deliver_result_path, out + "\n")
    return proc.returncode, cmd_display, out
