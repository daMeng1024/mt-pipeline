"""自动自测、审查与交付共用的业务结论。引擎正常退出只表示执行结束。"""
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


def business_items(progress: dict | None) -> list[dict]:
    return [i for i in (progress or {}).get("items", []) if not str(i["id"]).startswith("0.")]


def is_key_case(case: dict) -> bool:
    """方案用 [关键] 标出缺了就无法证明需求可用的场景。1.1 约定为主流程，旧方案没有标记时也算。"""
    return case["id"] == "1.1" or "[关键]" in f"{case.get('scenario', '')}{case.get('title', '')}"


def assess_selftest(progress: dict | None, report: str, required: list[dict] | None = None,
                    failed_ids: list[str] | None = None, *, require_schema: bool = False,
                    accepted_skips: list[str] | None = None) -> dict:
    """fail 仍需只读审查汇总，blocked 则留在自测补证。未通过的项不得靠下一轮跳过消除。

    key_skipped 是被跳过的关键场景，自测后由人工决定补测或接受，已接受的不再重复询问。
    """
    stats = summarize(progress)
    counts = stats["counts"]
    items = (progress or {}).get("items", [])
    by_id = {i["id"]: i for i in items}
    business = business_items(progress)
    failures = [i for i in business if i.get("status") == "fail"]
    interrupted = [i["id"] for i in items if i.get("status") == "blocked" or (
        i.get("status") == "skip" and re.search(
            r"(?:环境|服务)(?:不可用|未就绪|启动失败)|权限不足|(?:预算|额度)(?:不足|耗尽|用完)",
            str(i.get("note") or ""),
        )
    )]
    outstanding = {i["id"] for i in failures}
    outstanding.update(k for k in failed_ids or [] if by_id.get(k, {}).get("status") != "pass")
    summary = (f"通过 {counts['pass']}/{stats['total']}，失败 {counts['fail']}，"
               f"跳过 {counts['skip']}，未完成 {stats['total'] - stats['done']}")
    missing = [i["id"] for i in required or []
               if i["id"] not in by_id or any(i[k] != by_id[i["id"]].get(k) for k in ("scenario", "title"))]
    key_skipped = [i["id"] for i in required or []
                   if is_key_case(i) and i["id"] not in (accepted_skips or [])
                   and by_id.get(i["id"], {}).get("status") == "skip"]
    if not report.strip() or not items or len(by_id) != len(items):
        status, reason = "blocked", "报告或检查点缺失、编号重复，请补测"
    elif require_schema and by_id.get("0.ddl", {}).get("status") != "pass":
        status, reason = "blocked", "测试库表结构尚未核实，请只读确认 sql/pending 涉及的表与字段后续测"
    elif missing:
        status, reason = "blocked", "漏测或替换了已确认的检查点 " + "、".join(missing)
    elif interrupted:
        status, reason = "blocked", "待排除阻塞后续测 " + "、".join(interrupted)
    elif not stats["all_finished"] or counts["fail"] > len(failures):
        status, reason = "blocked", "准备失败或尚有未完成项，请排除阻塞后续测"
    elif failures:
        status, reason = "fail", "；".join(
            f"{i['id']} {i.get('title', '')} {i.get('note', '')}"[:300] for i in failures
        )
    elif outstanding:
        status, reason = "blocked", "上次失败项尚未复测通过 " + "、".join(sorted(outstanding))
    elif re.search(r"(?m)^[-#>* \t]*(?:自测|验证|最终)?结论[* \t]*[:：][* \t]*(?:不通过|未通过|失败|FAIL\b)", report, re.I):
        status, reason = "blocked", "报告明确未通过，但打卡中没有失败项，请核对并补测"
    elif not any(i.get("status") == "pass" for i in business):
        status, reason = "blocked", "没有验证任何业务场景，请排除阻塞后续测"
    elif counts["skip"]:
        skipped = [f"{i['id']} {i.get('note', '')}"[:120] for i in items if i.get("status") == "skip"]
        status = "warn"
        reason = (f"关键场景 {'、'.join(key_skipped)} 未验证，不算自测通过。" if key_skipped else "") \
            + "未验证项 " + "、".join(skipped)
    else:
        status, reason = "pass", ""
    return {"status": status, "detail": summary + ("。" + reason if reason else ""),
            "failed_ids": sorted(outstanding), **({"key_skipped": key_skipped} if key_skipped else {})}


def note_denials(gate: dict, denials: list[str]) -> dict:
    """自测期间有命令被拒。打卡决定能否放行，这里只把被拒内容写进结论，全部通过时降为 warn 提醒核对。"""
    if not denials:
        return gate
    shown = "；".join(d[:200] for d in denials[:3]) + (" 等" if len(denials) > 3 else "")
    return {**gate, "status": "warn" if gate["status"] == "pass" else gate["status"],
            "detail": f"{gate['detail']}。另有 {len(denials)} 条命令被拒，请核对相关场景：{shown}"}


def selftest_result(
    workspace: TaskWorkspace, report: str, *, require_schema: bool = False,
) -> tuple[str, str]:
    gate = assess_selftest(load_progress(workspace.selftest_progress_path), report, require_schema=require_schema)
    return ("fail" if gate["status"] == "blocked" else gate["status"]), gate["detail"]


def current_selftest(task: dict, workspace: TaskWorkspace) -> dict:
    """已记录的失败必须经过新一轮验证才能清除。兼容升级前已进入审查的任务。"""
    saved = (task.get("extra_context") or {}).get("selftest_gate")
    if saved:
        if saved.get("status") == "manual_pending":
            if task.get("status") == "WAIT_PLAN_APPROVAL" or task.get("selftest_mode") != "manual_local":
                return {}
            return dict(saved, status="blocked")
        return saved
    if task.get("selftest_mode", "auto_local") == "auto_local" and workspace.selftest_progress_path.exists():
        return assess_selftest(load_progress(workspace.selftest_progress_path),
                               workspace.read_text(workspace.selftest_report_path),
                               require_schema=bool(pending_schema_files(workspace)))
    return {}


def pending_selftest(gate: dict) -> dict:
    """新一轮构建开始时把上一轮结论标为待测。失败项留给本轮复测，was 记住上轮没有通过。"""
    was = gate.get("was") or (gate.get("status") if gate.get("status") in ("fail", "blocked") else "")
    kept = {k: v for k, v in gate.items() if k not in ("reused", "was")}
    return {**kept, "status": "pending", "detail": "本轮自测还没开始", **({"was": was} if was else {})}


def unresolved_selftest(gate: dict) -> bool:
    """有失败或阻塞还没复测通过，包括上轮失败、本轮还没开始测的情况。"""
    return gate.get("status") in ("fail", "blocked") or bool(gate.get("was"))


def _gate_of(task: dict, workspace: TaskWorkspace | None) -> dict:
    if workspace is None:
        workspace = TaskWorkspace("", task["workspace_dir"]) if task.get("workspace_dir") else None
    return current_selftest(task, workspace) if workspace else (task.get("extra_context") or {}).get("selftest_gate") or {}


def selftest_blocker(task: dict, workspace: TaskWorkspace | None = None) -> str:
    """起草和交付前的硬门禁。"""
    if (task.get("extra_context") or {}).get("pending_case_changes"):
        return "验收变更尚未确认，不能起草或交付"
    if (task.get("extra_context") or {}).get("planning_mode") == "openspec":
        from mt_pipeline.openspec_flow import approved
        try:
            approved(task, workspace or TaskWorkspace("", task["workspace_dir"]))
        except (ValueError, OSError, KeyError, TypeError) as exc:
            return f"OpenSpec 审批校验失败，不能交付。{exc}"
    gate = _gate_of(task, workspace)
    if (task.get("extra_context") or {}).get("planning_mode") == "openspec" and gate.get("key_skipped"):
        return "关键场景尚未验证，请补测或明确处理跳过项"
    if gate.get("status") == "pending":
        return "本轮改动还没自测，不能进入草稿或交付。请先完成审查和自测。"
    if gate.get("status") in ("fail", "blocked"):
        return "自测未通过，不能进入草稿或交付。请修复或补测。" + gate["detail"]
    return ""


def unit_only_blocker(task: dict, workspace: TaskWorkspace | None = None) -> str:
    """切到仅单测不能绕过还没复测通过的业务失败。"""
    if (task.get("extra_context") or {}).get("revision_required"):
        return "修订的验收场景必须复测，不能切换到仅单测"
    gate = _gate_of(task, workspace)
    if (task.get("extra_context") or {}).get("planning_mode") == "openspec" and gate.get("key_skipped"):
        return "关键场景尚未验证，请补测或明确处理跳过项"
    if unresolved_selftest(gate):
        detail = "未通过场景 " + "、".join(gate.get("failed_ids") or ["见自测报告"]) if gate["status"] == "pending" else gate["detail"]
        return "上次自测没有通过，不能改用仅单测代替。请修复或补测。" + detail
    return ""


def ignore_review_blocker(task: dict, workspace: TaskWorkspace | None = None) -> str:
    """忽略审查只放行审查意见。本轮还没自测时放行到自测，已测出的失败不能忽略。"""
    if (task.get("extra_context") or {}).get("pending_case_changes"):
        return "验收变更待确认，不能忽略"
    if _gate_of(task, workspace).get("status") != "pending":
        return selftest_blocker(task, workspace)
    if task.get("status") == "WAIT_REVIEW_DECISION" or task.get("current_stage") in ("review", "selftest"):
        return ""
    return "本轮还没进行到审查，没有可忽略的审查意见。请先重跑失败的步骤。"


def selftest_proof(task: dict[str, Any], workspace: TaskWorkspace) -> tuple[str, str]:
    """交付只认本轮证据。人工自测和仅单测沿用各自的证明。"""
    blocker = selftest_blocker(task, workspace)
    if blocker:
        return "fail", blocker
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
    gate = (task.get("extra_context") or {}).get("selftest_gate") or {}
    if workspace.implement_report_path.exists():
        impl = workspace.implement_report_path.stat()
        if impl.st_mtime >= started + 1 and impl.st_mtime_ns != gate.get("reused_implementation_ns"):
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
