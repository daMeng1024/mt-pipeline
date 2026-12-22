"""人工确认本轮验收报告。禅道只追加一次，写入结果不明时只回读。"""

from __future__ import annotations

import hashlib
import html
import json
import re
import subprocess
import tempfile
import urllib.parse
from pathlib import Path

from pydantic import BaseModel, Field, StrictBool

from mt_pipeline.acceptance_policy import acceptance_passed
from mt_pipeline.acceptance_zentao import summary_html
from mt_pipeline.mr_deliver import _build_deliver_env
from mt_pipeline.workspace import TaskWorkspace
from mt_pipeline.zentao import _strip_html


class ConfirmationError(RuntimeError):
    pass


class ConfirmAcceptanceRequest(BaseModel):
    confirmed: StrictBool
    run_id: int = Field(gt=0)
    report_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    attachment_hash: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")


_PRIVATE = re.compile(
    r"密码|口令|凭据|密钥|cookie|token|authorization|password|secret|api[_-]?key|bearer\s|"
    r"zentaosid|webhook|/(?:home|mnt|tmp)/|\{\{(?:file|image):", re.I
)


def _attachment(report: str, rid: int) -> dict:
    # 保留 Markdown 表格、代码块及换行。只发布用户可预览的文本，不读取报告中的文件指令。
    content = "".join(
        ("[已隐藏敏感内容]" + ("\n" if line.endswith("\n") else "")) if _PRIVATE.search(line) else line
        for line in report.splitlines(keepends=True)
    )
    return {"name": f"acceptance-{rid}.md", "content": content, "redacted": content != report,
            "sha256": hashlib.sha256(content.encode()).hexdigest()}


def _note(report: str, run_id: int, digest: str) -> str:
    """提取摘要候选行，同时兼容旧版纯文本备注回读。"""
    lines = ["【测试环境验收】", "公共测试环境验收通过，测试负责人已确认报告。"]
    in_code = False
    for raw in report.splitlines()[1:]:
        line = raw.strip()
        if line.startswith("```"):
            in_code = not in_code
            continue
        if in_code or not line or line.startswith(("> 更新时间", "验收结论", "截图 `acceptance-", "复核窗口")):
            continue
        if re.search(r"(?i)密码|口令|凭据|cookie|token|authorization|password|secret|/(home|mnt|tmp)/|\{\{(?:file|image):", line):
            continue
        if re.fullmatch(r"[|: -]+", line):
            continue
        line = re.sub(r"^#+\s*", "", line).replace("**", "").replace("`", "").strip("| ")
        line = re.sub(r"!?(\[[^\]]*\])\([^)]+\)", r"\1", line)
        lines.append(line.replace("{{", "｛｛").replace("}}", "｝｝").replace("|", " · "))
    lines.append(f"验收记录 #{run_id} · {digest[:12]}")
    return "\n".join(lines)


def confirmation_view(db, task: dict, runs: list[dict], report: str) -> dict | None:
    if not acceptance_passed(runs):
        return None
    rid = next(r["id"] for r in runs if r["stage"] == "acceptance")
    if not report.startswith(f"# 测试环境验收 · 第 {rid} 次执行\n") or not re.search(
        r"^验收结论[：:]通过\s*$", report, re.M
    ):
        return None
    digest = hashlib.sha256(report.encode()).hexdigest()
    key = {"run_id": rid, "report_hash": digest}
    previous = db.latest_acceptance_note(task["id"])
    status = "pending"
    if previous and previous.get("run_id") == rid:
        if previous.get("report_hash") != digest:
            return None
        status = previous["status"]
        # 旧版未决备注只回读原文，升级时不补发附件。
        if not previous.get("attachment_hash"):
            return {**key, "status": status, "note": _note(report, rid, digest), "attachment": None}
    attachment = _attachment(report, rid)
    if status != "pending" and previous["attachment_hash"] != attachment["sha256"]:
        return None
    lines = _note(attachment["content"], rid, digest).splitlines()
    items = []
    for line in lines[2:-1]:
        if line == "[已隐藏敏感内容]" or line.startswith("【相关SQL】"):
            continue
        text = re.sub(r"^(?:[-*+] |[0-9]+[.、] )", "", line)
        if not text.strip():
            continue
        items.append(text if len(text) <= 150 else text[:149] + "…")
        if len(items) == 5:
            break
    note = "\n".join([*lines[:2], *items, lines[-1]])
    return {**key, "status": status, "note": note, "note_html": summary_html(note), "attachment": attachment}


def current_confirmation(db, task: dict) -> dict | None:
    if not task.get("workspace_dir") or task["status"] != "DELIVERED":
        return None
    ws = TaskWorkspace(Path(task["workspace_dir"]).parent, task["workspace_dir"])
    return confirmation_view(db, task, db.list_step_runs(task["id"]), ws.read_text(ws.acceptance_path))


def validate_confirmation(view: dict | None, request: ConfirmAcceptanceRequest) -> None:
    if not request.confirmed or not view or view["run_id"] != request.run_id or view["report_hash"] != request.report_hash:
        raise ConfirmationError("验收报告已变化或未通过，请刷新后核对最新一轮报告")
    if request.attachment_hash != (view.get("attachment") or {}).get("sha256"):
        raise ConfirmationError("请刷新页面，核对本次要上传的 Markdown 附件后再确认")
    if view["status"] == "sent":
        raise ConfirmationError("本轮禅道备注已确认，请到「11.上线」查看执行结果或重试上线")


def _record(db, task: dict, view: dict, status: str) -> None:
    db.add_event(task["id"], "ACCEPTANCE_NOTE", "验收报告已确认，禅道备注" + (
        "已回读" if status == "sent" else "待回读"
    ), {"run_id": view["run_id"], "report_hash": view["report_hash"], "status": status,
        "attachment_hash": (view.get("attachment") or {}).get("sha256")})


def _zentao_env(config) -> dict:
    script = Path(config.paths.zentao_api_script).expanduser()
    env = _build_deliver_env(config)
    if not script.is_file() or not all(env.get(k) for k in ("ZENTAO_URL", "ZENTAO_ACCOUNT", "ZENTAO_PASSWORD")):
        raise ConfirmationError("未配置禅道脚本或登录环境，无法处理验收附件")
    return env


def _zentao(config, env: dict, mode: str, **payload) -> bool:
    script = Path(config.paths.zentao_api_script).expanduser()
    cmd = ["python3", "-I", str(Path(__file__).with_name("acceptance_zentao.py")), str(script), mode]
    try:
        proc = subprocess.run(cmd, input=json.dumps(payload).encode(), env=env, capture_output=True, timeout=150)
    except (OSError, subprocess.TimeoutExpired):
        return False
    return proc.returncode == 0


def _verify_existing(fetcher, config, task: dict, view: dict) -> bool:
    kind = task["item_type"]
    data = fetcher(config, item_type=kind, zentao_id=str(task["zentao_id"]))
    actions = data.get("actions") or (data.get(kind) or {}).get("actions") or []
    if isinstance(actions, dict):
        actions = actions.values()
    note, attachment = view["note"], view["attachment"]
    for action in actions:
        raw = str(action.get("comment") or "")
        comment = _strip_html(raw)
        if action.get("action") != "commented" or not all(line in comment for line in note.splitlines()):
            continue
        if not attachment:
            return True
        # 只核实本机配置的禅道链接，下载时按编号重新构造地址。
        env = _zentao_env(config)
        base = env["ZENTAO_URL"].rstrip("/")
        paths = (base, urllib.parse.urlsplit(base).path)
        match = re.search(r"""<a\b[^>]*\bhref=["']([^"']+)["'][^>]*>\s*"""
                          + re.escape(attachment["name"]) + r"\s*</a>", raw, re.I)
        if not match:
            continue
        link = html.unescape(match[1])
        for prefix in paths:
            file_id = re.fullmatch(re.escape(prefix) + r"/file-download-([0-9]+)\.html", link)
            if file_id:
                return _zentao(config, env, "verify", file_id=file_id[1], digest=attachment["sha256"])
    return False


def send_verified_note(config, db, task: dict, request: ConfirmAcceptanceRequest, fetcher) -> None:
    view = current_confirmation(db, task)
    validate_confirmation(view, request)
    if view["status"] == "pending":
        attachment = view["attachment"]
        data = attachment["content"].encode()
        if len(data) > 10 * 1024 * 1024:
            raise ConfirmationError("验收报告超过禅道附件 10 MB 限制，未发送备注")
        env = _zentao_env(config)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / attachment["name"]
            path.write_bytes(data)
            # 只用本次核对过的快照。上传或提交超时后只读，不再次写入。
            _record(db, task, view, "unverified")
            _zentao(config, env, "send", target=f'{task["item_type"]}-{task["zentao_id"]}',
                    path=str(path), note=view["note"])
    try:
        verified = _verify_existing(fetcher, config, task, view)
    except Exception:
        verified = False
    if not verified:
        raise ConfirmationError("禅道备注或报告附件未能核实，已停止上线。请核对禅道后再回读，不会重复发送")
    _record(db, task, view, "sent")


def run_confirmation(task_id: int, *, runner, coordinator, request: ConfirmAcceptanceRequest) -> None:
    db = runner.db
    task = db.get_task(task_id)
    rid = db.create_step_run(task_id=task_id, stage="acceptance_confirm", engine="script")
    ok = False
    summary = "确认流程未完成，请核对禅道备注和上线记录"
    try:
        db.update_step_run(rid, summary="核对测试人和验收报告，确认禅道备注后执行上线流程")
        runner._publish_state(task_id)
        report = coordinator.execute_release(
            zentao_id=str(task["zentao_id"]), item_type=task["item_type"],
            trigger_source=f"人工确认验收报告 #{request.run_id}",
            acceptance=(task_id, request),
        )
        ok = report.ok
        summary = "禅道已回读，上线流程执行成功" if ok else "上线受阻，请查看「11.上线」报告"
    except ConfirmationError as exc:
        summary = str(exc)
    except Exception:
        # 外部调用异常可能附带敏感请求参数，不向页面转发。
        summary = "确认流程异常，请检查禅道备注状态和「11.上线」记录"
    finally:
        db.finish_step_run(rid, status="SUCCESS" if ok else "FAILED", exit_code=0 if ok else 1, summary=summary)
