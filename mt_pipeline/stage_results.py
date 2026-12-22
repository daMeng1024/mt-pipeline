"""编码完成度、自测检查点与交付证据的共同判定。"""
from __future__ import annotations

import re
from datetime import datetime
from typing import Any

from mt_pipeline.selftest_progress import TS_FMT, load_progress, summarize
from mt_pipeline.sql_risk import split_sql_statements
from mt_pipeline.workspace import TaskWorkspace


def implementation_result(report: str) -> tuple[str, str]:
    """只认本次结尾的状态，兼容原有末行 TEST_DATA_DELTA 和多轮追加报告。"""
    tail = report.strip().splitlines()
    if tail and tail[-1].strip().startswith("TEST_DATA_DELTA:"):
        tail.pop()
    line = next((s.strip() for s in reversed(tail) if s.strip()), "")
    match = re.fullmatch(r"IMPL_STATUS:\s*(COMPLETE|PARTIAL|BLOCKED)(?:\s*\|\s*(.+))?", line)
    if not match:
        return "BLOCKED", ""
    status, reason = match.groups()
    if status == "PARTIAL" and not reason:
        return "BLOCKED", "未列出待补齐项，请核实实施报告"
    return status, reason or ""


def pending_schema_files(workspace: TaskWorkspace) -> list[str]:
    """只读扫描，含仅供测试库使用的 DDL。生产 SQL 风险检查会过滤这部分文件。"""
    root = workspace.dir / "sql" / "pending"
    files = []
    for path in sorted(root.rglob("*.sql")):
        rel = path.relative_to(root)
        if not path.is_file() or not path.resolve().is_relative_to(workspace.dir.resolve()):
            continue
        if re.search(r"rollback|回滚|回退|(?:^|/)(?:done|archive|backup|\.)(?:/|$)", str(rel), re.I):
            continue
        statements = split_sql_statements(path.read_text(encoding="utf-8-sig", errors="replace"))
        if any(re.match(r"(?:alter|create|drop|rename)\s+(?:unique\s+)?(?:table|index|view)\b", s, re.I)
               for s in statements):
            files.append(str(rel))
    return files


def selftest_result(
    workspace: TaskWorkspace, report: str, *, require_schema: bool = False
) -> tuple[str, str]:
    """判定本轮业务自测。准备项不能代替业务验证，续测沿用同轮起点。"""
    progress = load_progress(workspace.selftest_progress_path)
    if not report.strip() or not progress or not progress["items"]:
        return "fail", "缺少本轮自测报告或打卡记录，请补测"
    items = progress["items"]
    if require_schema and not any(it["id"] == "0.ddl" and it.get("status") == "pass" for it in items):
        return "fail", "测试库表结构尚未核实，请先确认 sql/pending 涉及的表与字段已就绪，再续测"
    stats = summarize(progress)
    counts = stats["counts"]
    summary = (
        f"通过 {counts['pass']}/{stats['total']}，失败 {counts['fail']}，"
        f"跳过 {counts['skip']}，未完成 {stats['total'] - stats['done']}"
    )
    if not stats["all_finished"] or not any(
        it.get("status") == "pass" and not str(it["id"]).startswith("0.") for it in items
    ):
        return "fail", f"{summary}。尚未完成业务验证，请处理阻塞后续测"
    if counts["fail"] or counts["skip"]:
        return "warn", f"{summary}。请核对失败和跳过项"
    return "pass", summary


def selftest_proof(task: dict[str, Any], workspace: TaskWorkspace) -> tuple[str, str]:
    """交付只认本轮证据。人工自测和仅单测沿用各自的证明。"""
    mode = task.get("selftest_mode") or "auto_local"
    if mode == "unit_only":
        return "pass", "仅单测模式，以构建与单测记录为准"
    report = workspace.read_text(workspace.selftest_report_path)
    if mode == "manual_local":
        if "人工自测记录与证据" in report and "- 结论：**通过**" in report:
            return "pass", "已提交人工自测记录"
        return "fail", "请确认人工自测结果"
    status, detail = selftest_result(workspace, report)
    if status == "fail":
        return status, detail
    progress = load_progress(workspace.selftest_progress_path)
    try:
        started = datetime.strptime(progress["started_at"], TS_FMT).timestamp()
    except (TypeError, KeyError, ValueError):
        return "warn", "缺少自测开始时间，无法确认本轮证据"
    if workspace.implement_report_path.exists() and workspace.implement_report_path.stat().st_mtime >= started + 1:
        return "fail", "自测开始后有新的编码报告，请重新验证本轮改动"
    if workspace.selftest_report_path.stat().st_mtime < started:
        return "fail", "自测报告早于本轮打卡，请重新验证"
    if status == "warn":
        return status, detail
    evidence = {
        str(p.relative_to(workspace.dir / "evidence"))
        for p in workspace.list_real_evidence_files()
        if not p.name.startswith("acceptance-") and p.stat().st_mtime >= started
    }
    referenced = {
        str(name).removeprefix("evidence/") for it in progress["items"]
        for name in (it.get("evidence") or [])
    }
    if referenced - evidence:
        return "warn", f"{detail}。有 {len(referenced - evidence)} 份打卡附件缺失或早于本轮自测"
    if referenced:
        return "pass", f"{detail}，本轮附件 {len(referenced)} 份"
    if re.search(r"\b(?:traceUUID|trace_?id)\s*[=:：]\s*[\w-]+|\bHTTP\s+2\d\d\b", report, re.I):
        return "pass", f"{detail}，本轮报告含接口或日志记录"
    return "warn", f"{detail}。未找到与本轮打卡关联的附件或接口记录"
