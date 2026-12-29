"""agent-workspace 产物目录管理，遵循 ~/agent-workspace/README.md 规范。"""

from __future__ import annotations

import json
import re
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional


def is_chat_upload_filename(filename: str) -> bool:
    """判断是否为聊天/钉钉沟通或禅道题面归档图片（非自测实证截图）。"""
    low = (Path(filename).name if filename else "").lower()
    return low.startswith(("chat-", "dingtalk-", "zentao-"))


def make_slug(title: str, max_len: int = 24) -> str:
    cleaned = re.sub(r"[^\w\u4e00-\u9fff-]+", "-", (title or "").strip())
    cleaned = re.sub(r"-{2,}", "-", cleaned).strip("-_")
    if not cleaned:
        return "task"
    return cleaned[:max_len].rstrip("-_") or "task"


_STAGE_REPORT_FILENAMES = frozenset(
    {
        "zentao.md",
        "requirement.md",
        "plan.md",
        "implement-report.md",
        "build-test-report.md",
        "selftest-report.md",
        "acceptance.md",
        "selftest-data.md",
        "code-review.md",
        "mr-triage.md",
        "mr-draft.md",
        "master-release.md",
    }
)
_UPDATED_AT_LINE_RE = re.compile(r"(?m)^>\s*更新时间：[^\n]*$")
_REVIEW_VERDICT_HEAD_RE = re.compile(r"^(?:PASS|PASS_WITH_NOTES|NEEDS_FIX)\b")


def stamp_markdown_updated_at(
    content: str, updated_at: Optional[str] = None
) -> str:
    """在阶段报告顶部幂等注入或刷新 `> 更新时间：YYYY-MM-DD HH:MM:SS`。

    若首行是 Markdown 标题（`# ...`）或审查结论标签（`PASS`/`PASS_WITH_NOTES`/`NEEDS_FIX`），
    插在首行紧下方，不破坏首行解析与末尾结构化标记。
    """
    if not content or not content.strip():
        return content
    ts = (updated_at or datetime.now().strftime("%Y-%m-%d %H:%M:%S")).strip()
    stamp_line = f"> 更新时间：{ts}"

    head_chunk = "\n".join(content.splitlines()[:25])
    if _UPDATED_AT_LINE_RE.search(head_chunk):
        replaced = _UPDATED_AT_LINE_RE.sub(stamp_line, content, count=1)
        return replaced.rstrip("\n") + "\n"

    lines = content.lstrip("\n").splitlines()
    first = lines[0].strip()
    if first.startswith("#") or _REVIEW_VERDICT_HEAD_RE.match(first):
        rest = "\n".join(lines[1:]).lstrip("\n")
        out = f"{lines[0]}\n\n{stamp_line}\n\n{rest}" if rest else f"{lines[0]}\n\n{stamp_line}"
    else:
        body = "\n".join(lines)
        out = f"{stamp_line}\n\n{body}"
    return out.rstrip("\n") + "\n"


class TaskWorkspace:
    """管理 Task 和 Bug 各自的工作目录与阶段产物。"""

    def __init__(self, root: Path | str, task_dir: Path | str) -> None:
        self.root = Path(root)
        self.dir = Path(task_dir)

    @staticmethod
    def item_root(workspace_root: Path | str, item_type: str) -> Path:
        return Path(workspace_root).expanduser() / ("bugs" if item_type == "bug" else "tasks")

    @classmethod
    def ensure(
        cls,
        workspace_root: Path | str,
        *,
        zentao_id: str,
        title: str,
        project: str,
        item_type: str = "task",
        branch: str = "",
        existing_dir: Optional[str] = None,
        instance_id: Optional[int] = None,
    ) -> "TaskWorkspace":
        root = Path(workspace_root).expanduser()

        if existing_dir:
            # 保留已绑定的历史路径，避免旧 Bug 重跑时丢失文档和附件。
            task_dir = Path(existing_dir)
        else:
            tasks_root = cls.item_root(root, item_type)
            existing_matches = sorted(p for p in tasks_root.glob(f"{zentao_id}-*") if p.is_dir())
            if existing_matches:
                task_dir = existing_matches[0]
            else:
                slug = make_slug(title)
                task_dir = tasks_root / f"{zentao_id}-{slug}"

        if instance_id is not None:
            if not existing_dir:
                task_dir = task_dir / "runs" / f"mt-{instance_id}"
            if (not task_dir.resolve().is_relative_to(root.resolve())
                    or task_dir.name != f"mt-{instance_id}" or task_dir.parent.name != "runs"
                    or task_dir.is_symlink() or task_dir.parent.is_symlink()):
                raise ValueError("OpenSpec 工作目录与任务实例不符")
            if not existing_dir and not (task_dir.parent.parent / "README.md").exists():
                parent = task_dir.parent.parent
                parent.mkdir(parents=True, exist_ok=True)
                cls(root, parent).write_readme(zentao_id=zentao_id, project=project, title=title,
                                              branch=branch, status="doing", preserve_if_exists=True)

        task_dir.mkdir(parents=True, exist_ok=True)
        (task_dir / "docs").mkdir(parents=True, exist_ok=True)
        ws = cls(root, task_dir)
        ws.write_readme(
            zentao_id=zentao_id,
            project=project,
            title=title,
            branch=branch,
            status="doing",
            preserve_if_exists=True,
        )
        return ws

    @property
    def readme_path(self) -> Path:
        return self.dir / "README.md"

    @property
    def docs_dir(self) -> Path:
        return self.dir / "docs"

    @property
    def evidence_dir(self) -> Path:
        d = self.dir / "evidence"
        d.mkdir(parents=True, exist_ok=True)
        return d

    @property
    def chat_uploads_dir(self) -> Path:
        """存放聊天/钉钉讨论上传图片（evidence/.chat/），与真实自测证据图物理隔离。"""
        d = self.evidence_dir / ".chat"
        d.mkdir(parents=True, exist_ok=True)
        return d

    def resolve_attachment_path(self, safe_name: str) -> Optional[Path]:
        """按新目录（evidence/.chat/）-> 历史兼容根目录（evidence/）解析聊天附件路径。"""
        if not safe_name:
            return None
        cand_new = (self.dir / "evidence" / ".chat") / safe_name
        if cand_new.is_file():
            return cand_new
        cand_legacy = (self.dir / "evidence") / safe_name
        if cand_legacy.is_file():
            return cand_legacy
        return None

    def list_real_evidence_files(self) -> List[Path]:
        """返回真实自测证据文件（支持 dt40/dt50 等子目录，自动排除 .chat 隐藏目录与历史 chat-/dingtalk- 贴图）。"""
        ev_root = self.dir / "evidence"
        if not ev_root.is_dir():
            return []
        root_resolved = ev_root.resolve()
        out: List[Path] = []
        for fp in sorted(ev_root.rglob("*")):
            if not fp.is_file():
                continue
            try:
                rel = fp.resolve().relative_to(root_resolved)
            except Exception:
                continue
            if any(part.startswith(".") for part in rel.parts):
                continue
            if is_chat_upload_filename(fp.name):
                continue
            out.append(fp)
        return out

    @property
    def sql_pending_dir(self) -> Path:
        d = self.dir / "sql" / "pending"
        d.mkdir(parents=True, exist_ok=True)
        return d

    @property
    def zentao_md_path(self) -> Path:
        return self.docs_dir / "zentao.md"

    @property
    def requirement_path(self) -> Path:
        return self.docs_dir / "requirement.md"

    @property
    def plan_path(self) -> Path:
        return self.docs_dir / "plan.md"

    @property
    def plan_review_path(self) -> Path:
        return self.docs_dir / "plan-review.md"

    @property
    def plan_review_json_path(self) -> Path:
        return self.docs_dir / "plan-review.json"

    @property
    def implement_report_path(self) -> Path:
        return self.docs_dir / "implement-report.md"

    @property
    def build_test_report_path(self) -> Path:
        return self.docs_dir / "build-test-report.md"

    @property
    def acceptance_path(self) -> Path:
        return self.docs_dir / "acceptance.md"

    @property
    def selftest_report_path(self) -> Path:
        return self.docs_dir / "selftest-report.md"

    @property
    def selftest_data_path(self) -> Path:
        return self.docs_dir / "selftest-data.md"

    @staticmethod
    def usable_data_text(raw: str) -> bool:
        """历史版本会把额度报错或引擎摘要当成清单，保留原件但不再提供给下游。"""
        from mt_pipeline.engines import detect_quota_or_rate_limit_error

        body = _UPDATED_AT_LINE_RE.sub("", raw).strip()
        if not body or detect_quota_or_rate_limit_error(body) or re.search(
            r"(?im)^\s*(?:[-*+>#]+\s*)?(?:error[:：]|you.ve hit your|rate limit|usage limit|api error|"
            r"limit reached|额度(?:已耗尽|不足)|请求失败|\[mock\])", body
        ):
            return False
        return bool(re.search(r"(?m)^\s*(?:[-*+] |\||\d+[.、] |#{1,6} .+\n.+)", body))

    def valid_selftest_data(self) -> str:
        """预造工作区的输出指向临时文件，读上轮已发布内容仍走正式路径。"""
        raw = self.read_text(self.docs_dir / "selftest-data.md")
        return raw if self.usable_data_text(raw) else ""

    @property
    def selftest_progress_path(self) -> Path:
        return self.docs_dir / "selftest-progress.json"

    @property
    def review_report_path(self) -> Path:
        return self.docs_dir / "code-review.md"

    @property
    def mr_triage_path(self) -> Path:
        return self.docs_dir / "mr-triage.md"

    @property
    def mr_draft_json_path(self) -> Path:
        return self.docs_dir / "mr-draft.json"

    @property
    def mr_draft_md_path(self) -> Path:
        return self.docs_dir / "mr-draft.md"

    @property
    def mr_commit_path(self) -> Path:
        return self.docs_dir / "mr-commit.txt"

    @property
    def mr_desc_path(self) -> Path:
        return self.docs_dir / "mr-desc.md"

    @property
    def zentao_note_path(self) -> Path:
        return self.docs_dir / "zentao-note.txt"

    @property
    def deliver_result_path(self) -> Path:
        return self.docs_dir / "deliver-result.txt"

    @property
    def master_release_md_path(self) -> Path:
        return self.docs_dir / "master-release.md"

    def write_readme(
        self,
        *,
        zentao_id: str,
        project: str,
        title: str,
        branch: str = "",
        status: str = "doing",
        preserve_if_exists: bool = False,
    ) -> None:
        if preserve_if_exists and self.readme_path.exists():
            # 只更新 branch/status 字段，不覆盖用户可能写过的说明
            content = self.readme_path.read_text(encoding="utf-8")
            if branch:
                content = re.sub(
                    r"(?m)^branch:.*$", f"branch: {branch}", content, count=1
                )
            content = re.sub(
                r"(?m)^status:.*$", f"status: {status}", content, count=1
            )
            self.readme_path.write_text(content, encoding="utf-8")
            return

        created = datetime.now().strftime("%Y-%m-%d")
        safe_title = (title or f"禅道 {zentao_id}").replace("\n", " ").strip()
        text = (
            "---\n"
            f"id: {zentao_id}\n"
            f"project: {project}\n"
            f"title: {safe_title}\n"
            f"branch: {branch}\n"
            f"created: {created}\n"
            f"status: {status}\n"
            "---\n\n"
            f"{safe_title}（由 mt-pipeline 流水台管理）。\n"
        )
        self.readme_path.write_text(text, encoding="utf-8")

    def _is_stage_report_path(self, path: Path) -> bool:
        try:
            return (
                path.name in _STAGE_REPORT_FILENAMES
                and path.resolve().parent == self.docs_dir.resolve()
            )
        except OSError:
            return path.name in _STAGE_REPORT_FILENAMES and path.parent == self.docs_dir

    def read_text(self, path: Path) -> str:
        if not path.exists():
            return ""
        return path.read_text(encoding="utf-8", errors="replace")

    def write_text(
        self,
        path: Path,
        content: str,
        *,
        stamp_updated_at: Optional[bool] = None,
        updated_at: Optional[str] = None,
    ) -> None:
        should_stamp = (
            self._is_stage_report_path(path)
            if stamp_updated_at is None
            else bool(stamp_updated_at)
        )
        final_content = (
            stamp_markdown_updated_at(content, updated_at=updated_at)
            if should_stamp
            else content
        )
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(final_content, encoding="utf-8")

    def touch_report_updated_at(
        self, path: Path, updated_at: Optional[str] = None
    ) -> None:
        """当 AI 子进程直接通过工具写盘阶段报告时，在阶段收尾确定性补齐/刷新更新时间。"""
        if not path.is_file():
            return
        raw = self.read_text(path)
        if not raw.strip():
            return
        self.write_text(
            path, raw, stamp_updated_at=True, updated_at=updated_at
        )

    def read_mr_draft(self) -> Dict[str, Any]:
        draft: Dict[str, Any] = {
            "commit_message": self.read_text(self.mr_commit_path),
            "mr_title": "",
            "mr_description": self.read_text(self.mr_desc_path),
            "zentao_note": self.read_text(self.zentao_note_path),
            "dry_run_output": "",
            "suggested_files": [],
            "mr_comment_replies": {},
        }
        if self.mr_draft_json_path.exists():
            try:
                loaded = json.loads(self.mr_draft_json_path.read_text(encoding="utf-8"))
                if isinstance(loaded, dict):
                    draft.update({k: v for k, v in loaded.items() if v is not None})
            except json.JSONDecodeError:
                pass
        if not draft.get("mr_title") and draft.get("commit_message"):
            draft["mr_title"] = draft["commit_message"].splitlines()[0].strip()
        return draft

    def render_mr_draft_markdown(self, draft: Optional[Dict[str, Any]] = None) -> str:
        """按 /mr 流程标准草稿格式渲染 docs/mr-draft.md，供钉钉分段查看与全屏阅读页使用。"""
        d = draft if draft is not None else self.read_mr_draft()
        commit_msg = (d.get("commit_message") or "").strip() or "（空）"
        mr_title = (d.get("mr_title") or "").strip() or "（空）"
        mr_desc = (d.get("mr_description") or "").strip() or "（空）"
        zt_note = (d.get("zentao_note") or "").strip() or "（空）"
        files = d.get("suggested_files") or []
        dry_run = (d.get("dry_run_output") or "").strip()

        lines = [
            f"# MR 交付草稿预览",
            "",
            f"- **MR 标题**：{mr_title}",
            f"- **变更文件数**：共 {len(files)} 个",
            "",
            "## 1. Commit 信息",
            "",
            "```text",
            commit_msg,
            "```",
            "",
            "## 2. MR 描述",
            "",
            mr_desc,
            "",
            "## 3. 禅道备注",
            "",
            "```text",
            zt_note,
            "```",
            "",
            f"## 4. 待提交文件清单（共 {len(files)} 个）",
            "",
        ]
        if files:
            lines.extend(f"- `{p}`" for p in files)
        else:
            lines.append("- （无未提交改动）")
        if dry_run:
            lines.extend(
                [
                    "",
                    "## 5. mr-create.sh 预检输出",
                    "",
                    "```text",
                    dry_run[:3000],
                    "```",
                ]
            )
        return stamp_markdown_updated_at("\n".join(lines).strip() + "\n")

    def write_mr_draft(self, draft: Dict[str, Any]) -> Dict[str, Any]:
        merged = self.read_mr_draft()
        for key in (
            "commit_message",
            "mr_title",
            "mr_description",
            "zentao_note",
            "dry_run_output",
            "suggested_files",
            "mr_comment_replies",
            "whitespace_check_error",
        ):
            if key in draft and draft[key] is not None:
                merged[key] = draft[key]
        if not merged.get("mr_title") and merged.get("commit_message"):
            merged["mr_title"] = merged["commit_message"].splitlines()[0].strip()

        self.write_text(self.mr_commit_path, merged.get("commit_message", ""))
        self.write_text(self.mr_desc_path, merged.get("mr_description", ""))
        self.write_text(self.zentao_note_path, merged.get("zentao_note", ""))
        self.write_text(
            self.mr_draft_json_path,
            json.dumps(merged, ensure_ascii=False, indent=2),
        )
        self.write_text(self.mr_draft_md_path, self.render_mr_draft_markdown(merged))
        return merged

    def read_selftest_progress(self) -> Optional[Dict[str, Any]]:
        from mt_pipeline.selftest_progress import load_progress, summarize

        data = load_progress(self.selftest_progress_path)
        if data is None:
            return None
        return {**data, "summary": summarize(data)}

    def snapshot_artifacts(self) -> Dict[str, Any]:
        data = self.valid_selftest_data()
        return {
            "workspace_dir": str(self.dir),
            "zentao_md": self.read_text(self.zentao_md_path),
            "requirement_md": self.read_text(self.requirement_path),
            "plan_md": self.read_text(self.plan_path),
            "implement_report_md": self.read_text(self.implement_report_path),
            "build_test_report_md": self.read_text(self.build_test_report_path),
            "selftest_data_md": data,
            "selftest_data_invalid": not data and self.selftest_data_path.is_file(),
            "selftest_report_md": self.read_text(self.selftest_report_path),
            "acceptance_md": self.read_text(self.acceptance_path),
            "selftest_progress": self.read_selftest_progress(),
            "review_report_md": self.read_text(self.review_report_path),
            "mr_triage_md": self.read_text(self.mr_triage_path),
            "mr_draft": self.read_mr_draft(),
            "deliver_result": self.read_text(self.deliver_result_path),
            "master_release_md": self.read_text(self.master_release_md_path),
            "evidence_files": [
                p.resolve().relative_to((self.dir / "evidence").resolve()).as_posix()
                for p in self.list_real_evidence_files()
            ],
        }
