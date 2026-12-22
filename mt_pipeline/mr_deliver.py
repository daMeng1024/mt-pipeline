"""MR 与禅道交付封装：安全调用可配置的 mr-create.sh 交付脚本。"""

from __future__ import annotations

import os
import re
import subprocess
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

from mt_pipeline.config import AppConfig
from mt_pipeline.multi_repo import (
    build_merged_zentao_vars,
    get_task_bound_repos,
    group_selected_files_by_repo,
    parse_mr_urls_from_deliver_output,
)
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


_HUNK_ADDED_RE = re.compile(r"^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@")


def _parse_added_line_numbers(repo_path: Path, rel_path: str) -> Set[int]:
    """返回 tracked 文件相对 HEAD 新增/修改行的 1-based 行号集合。"""
    proc = subprocess.run(
        ["git", "-C", str(repo_path), "diff", "-U0", "HEAD", "--", rel_path],
        capture_output=True,
        text=True,
        timeout=30,
    )
    added: Set[int] = set()
    for ln in (proc.stdout or "").splitlines():
        m = _HUNK_ADDED_RE.match(ln)
        if not m:
            continue
        start = int(m.group(1))
        cnt = int(m.group(2)) if m.group(2) is not None else 1
        for num in range(start, start + cnt):
            added.add(num)
    return added


def _strip_trailing_ws_on_lines(raw: bytes, target_lines: Optional[Set[int]]) -> bytes:
    """仅对 target_lines（None 表示全文件）剥离行尾空格/Tab 与文件尾多余连续空行，保留原换行符风格。"""
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        return raw
    lines = text.splitlines(keepends=True)
    if not lines:
        return raw

    out_lines: List[str] = []
    for idx, line in enumerate(lines, 1):
        if target_lines is None or idx in target_lines:
            if line.endswith("\r\n"):
                nl, body = "\r\n", line[:-2]
            elif line.endswith("\n"):
                nl, body = "\n", line[:-1]
            elif line.endswith("\r"):
                nl, body = "\r", line[:-1]
            else:
                nl, body = "", line
            out_lines.append(body.rstrip(" \t") + nl)
        else:
            out_lines.append(line)

    # 清理文件末尾多余空行（new blank line at EOF）：仅当末尾空行属于本次新增行时裁剪
    while len(out_lines) >= 1 and out_lines[-1] in ("\n", "\r\n", "\r"):
        last_idx = len(out_lines)
        if target_lines is not None and last_idx not in target_lines:
            break
        out_lines.pop()

    return "".join(out_lines).encode("utf-8")


def _is_head_crlf(repo: Path, rel_path: str) -> bool:
    """判断仓库 HEAD 中该文件本身是否采用 CRLF 换行风格（避免沿用原文件换行被误判为行尾空白）。"""
    proc = subprocess.run(
        ["git", "--no-optional-locks", "-C", str(repo), "show", f"HEAD:{rel_path}"],
        capture_output=True,
        timeout=10,
    )
    return proc.returncode == 0 and b"\r\n" in (proc.stdout or b"")


def _with_cr_at_eol_env(
    base_env: Dict[str, str], repo_path: str | Path, files: List[str]
) -> Dict[str, str]:
    """若本次待提交的已跟踪文件在 HEAD 中本就为 CRLF，则向 git 注入 core.whitespace=cr-at-eol。"""
    repo = Path(repo_path)
    if not repo.exists() or not files:
        return base_env
    if not any(_is_head_crlf(repo, f.strip()) for f in files if f and f.strip()):
        return base_env
    env = dict(base_env)
    try:
        idx = int(env.get("GIT_CONFIG_COUNT") or "0")
    except ValueError:
        idx = 0
    env["GIT_CONFIG_COUNT"] = str(idx + 1)
    env[f"GIT_CONFIG_KEY_{idx}"] = "core.whitespace"
    env[f"GIT_CONFIG_VALUE_{idx}"] = "cr-at-eol"
    return env


def check_worktree_whitespace(
    repo_path: str | Path,
    files: List[str],
    *,
    auto_fix: bool = False,
) -> Tuple[int, str, List[str]]:
    """对工作区变更文件（含未暂存与新增文件）执行 git diff --check 预检，可选自动清理新增行尾空白与文件尾空行。
    返回 (exit_code, issues_output, fixed_files)。
    """
    repo = Path(repo_path)
    cleaned = [f.strip() for f in (files or []) if f and f.strip()]
    if not cleaned or not repo.exists():
        return 0, "", []

    tracked: List[str] = []
    untracked: List[str] = []
    for rel in cleaned:
        fp = repo / rel
        if not fp.is_file() or fp.is_symlink():
            continue
        is_tr = (
            subprocess.run(
                ["git", "-C", str(repo), "ls-files", "--error-unmatch", "--", rel],
                capture_output=True,
                timeout=10,
            ).returncode
            == 0
        )
        if is_tr:
            tracked.append(rel)
        else:
            untracked.append(rel)

    fixed_files: List[str] = []
    if auto_fix:
        for rel in tracked:
            fp = repo / rel
            raw = fp.read_bytes()
            if b"\x00" in raw:
                continue
            added = _parse_added_line_numbers(repo, rel)
            if not added:
                continue
            new_raw = _strip_trailing_ws_on_lines(raw, added)
            if new_raw != raw:
                fp.write_bytes(new_raw)
                fixed_files.append(rel)
        for rel in untracked:
            fp = repo / rel
            raw = fp.read_bytes()
            if b"\x00" in raw:
                continue
            new_raw = _strip_trailing_ws_on_lines(raw, None)
            if new_raw != raw:
                fp.write_bytes(new_raw)
                fixed_files.append(rel)

    issue_chunks: List[str] = []
    if tracked:
        crlf_tracked = [rel for rel in tracked if _is_head_crlf(repo, rel)]
        lf_tracked = [rel for rel in tracked if rel not in crlf_tracked]
        for group_files, allow_cr in ((crlf_tracked, True), (lf_tracked, False)):
            if not group_files:
                continue
            cmd_d = ["git", "--no-optional-locks", "-C", str(repo)]
            if allow_cr:
                cmd_d.extend(["-c", "core.whitespace=cr-at-eol"])
            cmd_d.extend(["diff", "HEAD", "--check", "--", *group_files])
            proc_t = subprocess.run(
                cmd_d,
                capture_output=True,
                text=True,
                timeout=30,
            )
            out_t = ((proc_t.stdout or "") + "\n" + (proc_t.stderr or "")).strip()
            if proc_t.returncode != 0 and out_t:
                issue_chunks.append(out_t)

    for rel in untracked:
        fp = repo / rel
        raw = fp.read_bytes()
        if b"\x00" in raw:
            continue
        proc_u = subprocess.run(
            ["git", "-C", str(repo), "diff", "--no-index", "--check", "--", "/dev/null", rel],
            capture_output=True,
            text=True,
            timeout=15,
        )
        out_u = (proc_u.stdout or "").strip()
        if proc_u.returncode >= 2 and out_u:
            issue_chunks.append(out_u)

    joined = "\n".join(issue_chunks).strip()
    return (2 if joined else 0), joined, fixed_files


def _is_in_git_index(repo: Path, rel_path: str) -> bool:
    return (
        subprocess.run(
            ["git", "-C", str(repo), "ls-files", "--error-unmatch", "--", rel_path],
            capture_output=True,
            timeout=10,
        ).returncode
        == 0
    )


def _exists_in_git_head(repo: Path, rel_path: str) -> bool:
    return (
        subprocess.run(
            ["git", "-C", str(repo), "cat-file", "-e", f"HEAD:{rel_path}"],
            capture_output=True,
            timeout=10,
        ).returncode
        == 0
    )


def stage_selected_files(repo_path: str | Path, files: List[str]) -> Tuple[int, str]:
    """按用户勾选的文件逐个 git add，绝不执行 git add -A。

    兼容 AI 使用 `git rm <path>` 已同时从工作区和暂存区删除文件（D 态）的场景：
    若路径既不在磁盘上也已不在当前 index 中，但在 HEAD 中存在，说明删除动作已在暂存区就绪，
    无需再传给 `git add --`（避免触发 `pathspec ... did not match any files`）。
    """
    p = Path(repo_path)
    cleaned = [f.strip() for f in files if f and f.strip()]
    if not cleaned:
        return 0, "未传新暂存文件（保留已有暂存区）"

    to_add: List[str] = []
    already_staged_deletions: List[str] = []
    for rel in cleaned:
        fp = p / rel
        if fp.exists() or fp.is_symlink() or _is_in_git_index(p, rel):
            to_add.append(rel)
        elif _exists_in_git_head(p, rel):
            already_staged_deletions.append(rel)
        else:
            to_add.append(rel)

    if not to_add:
        return 0, f"所选 {len(already_staged_deletions)} 个删除文件已在暂存区就绪"

    # 对 D 盘/CRLF 敏感仓库使用标准 git add -- <paths>；遇瞬时 index.lock 争用时短暂退避重试
    delays = (0.25, 0.5, 1.0, 1.5)
    last_rc = 1
    last_out = ""
    for attempt in range(len(delays) + 1):
        proc = subprocess.run(
            ["git", "-C", str(p), "add", "--", *to_add],
            capture_output=True,
            text=True,
            timeout=60,
        )
        last_rc = proc.returncode
        last_out = ((proc.stdout or "") + "\n" + (proc.stderr or "")).strip()
        if last_rc == 0 or "index.lock" not in last_out.lower() or attempt >= len(delays):
            return last_rc, last_out
        time.sleep(delays[attempt])
    return last_rc, last_out


def has_staged_or_unpushed_changes(repo_path: str | Path) -> bool:
    p = Path(repo_path)
    rc_idx = subprocess.run(
        ["git", "--no-optional-locks", "-C", str(p), "diff", "--cached", "--quiet"],
        capture_output=True,
    ).returncode
    if rc_idx != 0:
        return True
    # 检查是否有已 commit 但未 push 的改动
    proc = subprocess.run(
        ["git", "--no-optional-locks", "-C", str(p), "status", "-sb"],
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
        check_worktree_whitespace(repo_path, selected_files, auto_fix=True)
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
        env=_with_cr_at_eol_env(_build_deliver_env(config), repo_path, selected_files),
        timeout=180,
    )
    out = ((proc.stdout or "") + "\n" + (proc.stderr or "")).strip()
    workspace.write_text(workspace.deliver_result_path, out + "\n")
    return proc.returncode, cmd_display, out


def execute_multi_repo_mr_deliver(
    config: AppConfig,
    *,
    task: Dict[str, Any],
    workspace: TaskWorkspace,
    selected_files: List[str],
    write_zentao_note: bool,
    dry_run_only: bool = False,
    commits_by_slot: Optional[Dict[str, str]] = None,
) -> Tuple[int, str, str]:
    """支持 1~N 个已绑定仓库的受控交付：
    - 单仓交付（仅 1 个绑定仓）：直接走原 `execute_mr_deliver`；
    - 多仓交付：逐仓 `git add` + `mr-create.sh`（不带 `--zentao`）推送并创建各仓 MR，
      全部成功后通过同目录 `zentao-note.py` 一次性写入 **1 条** 汇总全部仓库 commit 号与 MR 链接的禅道备注。
    """
    bound_repos = get_task_bound_repos(task)
    if not bound_repos:
        rpath = str(task.get("repo_path") or "").strip()
        if not rpath:
            raise DeliverError("当前任务尚未绑定任何编码仓库")
        return execute_mr_deliver(
            config,
            task=task,
            workspace=workspace,
            repo_path=rpath,
            selected_files=selected_files,
            write_zentao_note=write_zentao_note,
            dry_run_only=dry_run_only,
        )

    grouped = group_selected_files_by_repo(bound_repos, selected_files)
    if dry_run_only:
        active_repos = [
            b
            for b in bound_repos
            if grouped.get(b["repo_slot"]) or not selected_files
        ]
    else:
        active_repos = [b for b in bound_repos if grouped.get(b["repo_slot"])]

    if not active_repos:
        raise DeliverError("未匹配到任何目标仓库的待提交文件，请先勾选要提交的文件")

    if len(active_repos) == 1 and len(bound_repos) == 1:
        only = active_repos[0]
        return execute_mr_deliver(
            config,
            task=task,
            workspace=workspace,
            repo_path=only["repo_path"],
            selected_files=grouped.get(only["repo_slot"], []),
            write_zentao_note=write_zentao_note,
            dry_run_only=dry_run_only,
        )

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

    env = _build_deliver_env(config)
    zt_arg = f"{task['item_type']}-{task['zentao_id']}"
    zentao_note_text = workspace.read_text(workspace.zentao_note_path).strip()
    want_zt = bool(write_zentao_note and zentao_note_text)
    zentao_note_py = script.resolve().parent / "zentao-note.py"

    # 第一阶段：正式交付前先对所有待交付仓库做行尾空白清理与 git add，任一仓失败在 push 前提前阻断
    if not dry_run_only:
        for b in active_repos:
            r_files = grouped.get(b["repo_slot"], [])
            check_worktree_whitespace(b["repo_path"], r_files, auto_fix=True)
            rc_add, out_add = stage_selected_files(b["repo_path"], r_files)
            if rc_add != 0:
                raise DeliverError(f"[{b['project']}/{b['repo_slot']}] git add 失败: {out_add}")

    cmd_displays: List[str] = []
    out_sections: List[str] = []
    repo_deliveries: List[Dict[str, str]] = []

    # 第二阶段：逐仓调用 mr-create.sh（多仓模式下不在单仓内直接发禅道，留到全部 MR 就绪后合并发 1 条）
    use_inline_last_repo_zt = bool(want_zt and not zentao_note_py.is_file() and len(active_repos) == 1)
    for idx, b in enumerate(active_repos):
        cmd = [
            "bash",
            str(script),
            "--repo",
            str(b["repo_path"]),
            "--title",
            mr_title,
            "--desc-file",
            str(workspace.mr_desc_path),
            "--commit-msg-file",
            str(workspace.mr_commit_path),
        ]
        if use_inline_last_repo_zt and idx == len(active_repos) - 1:
            cmd.extend(["--zentao", zt_arg, "--zentao-note-file", str(workspace.zentao_note_path)])
        if dry_run_only:
            cmd.append("--dry-run")

        cmd_str = " ".join(cmd)
        cmd_displays.append(cmd_str)
        r_files = grouped.get(b["repo_slot"], [])
        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            env=_with_cr_at_eol_env(env, b["repo_path"], r_files),
            timeout=180,
        )
        out = ((proc.stdout or "") + "\n" + (proc.stderr or "")).strip()
        out_sections.append(f"=== [{b['project']} / {b['repo_slot']}] ===\n{out}")
        if proc.returncode != 0:
            combined_fail = "\n\n".join(out_sections).strip()
            workspace.write_text(workspace.deliver_result_path, combined_fail + "\n")
            return proc.returncode, " && ".join(cmd_displays), combined_fail

        commit_sha = ""
        branch_now = str(b.get("branch_name") or task.get("branch_name") or "")
        try:
            p_sha = subprocess.run(
                ["git", "-C", str(b["repo_path"]), "log", "-1", "--format=%h"],
                capture_output=True,
                text=True,
                timeout=8,
            )
            if p_sha.returncode == 0:
                commit_sha = (p_sha.stdout or "").strip()
            p_br = subprocess.run(
                ["git", "-C", str(b["repo_path"]), "rev-parse", "--abbrev-ref", "HEAD"],
                capture_output=True,
                text=True,
                timeout=8,
            )
            if p_br.returncode == 0 and (p_br.stdout or "").strip():
                branch_now = (p_br.stdout or "").strip()
        except Exception:
            pass
        dev_url, master_url = parse_mr_urls_from_deliver_output(out)
        repo_deliveries.append(
            {
                "project": b["project"],
                "repo_slot": b["repo_slot"],
                "branch": branch_now,
                "commit_sha": commit_sha,
                "dev_mr_url": dev_url,
                "master_mr_url": master_url,
            }
        )

    # 第三阶段：多仓合并写入唯一 1 条禅道备注（或 dry-run 预检禅道备注）
    if want_zt and not use_inline_last_repo_zt:
        merged_vars = build_merged_zentao_vars(repo_deliveries)
        if zentao_note_py.is_file():
            zt_cmd = [
                "python3",
                "-I",
                str(zentao_note_py),
                "--target",
                zt_arg,
                "--file",
                str(workspace.zentao_note_path),
            ]
            for vk, vv in merged_vars.items():
                zt_cmd.extend(["--var", f"{vk}={vv}"])
            if not dry_run_only:
                zt_cmd.append("--send")
            # 附带 ` --zentao <zt_arg> ` 摘要标识，确保 zentao_note_delivered(step_runs) 准确识别
            zt_cmd_disp = " ".join(zt_cmd) + (f" # --zentao {zt_arg}" if not dry_run_only else " # --dry-run")
            cmd_displays.append(zt_cmd_disp)
            proc_zt = subprocess.run(
                zt_cmd,
                capture_output=True,
                text=True,
                env=env,
                timeout=90,
            )
            out_zt = ((proc_zt.stdout or "") + "\n" + (proc_zt.stderr or "")).strip()
            out_sections.append(f"=== [合并禅道备注 {zt_arg}] ===\n{out_zt}")
            if proc_zt.returncode != 0:
                combined_zt_fail = "\n\n".join(out_sections).strip()
                workspace.write_text(workspace.deliver_result_path, combined_zt_fail + "\n")
                return proc_zt.returncode, " && ".join(cmd_displays), combined_zt_fail
        else:
            # 离线测试桩兼容（无 zentao-note.py 时记录合并摘要并标记 --zentao）
            var_preview = ", ".join(f"{k}={v}" for k, v in merged_vars.items())
            tag_flag = "--dry-run" if dry_run_only else f"--zentao {zt_arg}"
            cmd_displays.append(f"merged-zentao-note {tag_flag}")
            out_sections.append(f"=== [合并禅道备注 {zt_arg}] ===\nVARS: {var_preview}")

    combined_out = "\n\n".join(out_sections).strip()
    workspace.write_text(workspace.deliver_result_path, combined_out + "\n")
    if commits_by_slot is not None and not dry_run_only:
        commits_by_slot.update({d["repo_slot"]: d["commit_sha"] for d in repo_deliveries})
    return 0, " && ".join(cmd_displays), combined_out
