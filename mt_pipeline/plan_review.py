"""方案复核：两家并行只读检查，作者统一查证改稿，仅业务、范围和不可逆选择交给用户。

复核只是给方案加一道检查，任何一步失败都保留原方案并写明原因，不阻断闸门 A。
"""

from __future__ import annotations

import json
import re
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Dict, List, Optional

from mt_pipeline import openspec_flow, requirement_sync, rework
from mt_pipeline.config import AppConfig, StageEngineConfig
from mt_pipeline.db import utc_now_iso
from mt_pipeline.engines import detect_quota_or_rate_limit_error, is_missing_session_error
from mt_pipeline.gates import snapshot_dirty_fingerprint
from mt_pipeline.multi_repo import known_project_names, parse_target_projects_from_plan
from mt_pipeline.prompts import (
    CHAT_REPLY_START,
    build_plan_review_prompt,
    build_plan_revise_prompt,
    split_chat_reply_and_plan,
)
from mt_pipeline.requirement_sync import body, version

STAGE = "plan_review"
RESULT_LABELS = {"ask_user": "待你判断", "unverified": "技术待核实", "adopted": "已改进方案",
                 "rejected": "未采纳", "duplicate": "已合并"}
_ENGINE_LABELS = {"claude": "Claude", "codex": "Codex", "agy": "AGY", "mock": "Mock"}
_BLOCK = re.compile(r"```plan-review-json[ \t]*\n(.*?)\n[ \t]*```", re.S)
_MAX_ITEMS = 8


def engine_label(engine: str) -> str:
    key = (engine or "").strip().lower()
    return _ENGINE_LABELS.get(key, key or "?")


def pick_reviewers(config: AppConfig, author_engine: str) -> List[StageEngineConfig]:
    """取候选里与作者不同的前两家。mock 演练时复核也用 mock，避免误耗真实额度。"""
    author = (author_engine or "").strip().lower()
    picked: List[StageEngineConfig] = []
    for cfg in config.plan_review.reviewers:
        engine = (cfg.engine or "").strip().lower()
        if author == "mock":
            picked.append(cfg.model_copy(update={"engine": "mock", "model": "", "effort": ""}))
        elif engine != author:
            picked.append(cfg.model_copy())
    for cfg in picked:
        cfg.readonly = True
    return picked[:2]


def _payload(text: str, key: str) -> Optional[dict]:
    """取最后一个合法的 plan-review-json 代码块。没有合法块返回 None，区别于「没发现问题」的空列表。"""
    for match in reversed(list(_BLOCK.finditer(text or ""))):
        try:
            data = json.loads(match.group(1))
        except json.JSONDecodeError:
            continue
        if isinstance(data, dict) and isinstance(data.get(key), list):
            return data
    return None


def parse_block(text: str, key: str) -> Optional[List[Dict[str, Any]]]:
    data = _payload(text, key)
    return [row for row in data[key] if isinstance(row, dict)] if data else None


def _clip(value: Any, limit: int) -> str:
    return str(value or "").strip()[:limit]


def _to_items(label: str, text: str) -> List[Dict[str, Any]]:
    rows = parse_block(text, "findings")
    if rows is None:
        # 没按格式返回时不丢意见，原文交给作者核实。
        rows = [{"level": "P1", "title": "未按格式返回，见原文", "evidence": text.strip()[:4000]}]
    return [
        {
            "id": f"{label}-{index}",
            "reviewer": label,
            "level": "P1" if _clip(row.get("level"), 4).upper() == "P1" else "P2",
            "title": _clip(row.get("title"), 200) or "（未写标题）",
            "evidence": _clip(row.get("evidence"), 4000),
            "scenario": _clip(row.get("scenario"), 1500),
            "suggestion": _clip(row.get("suggestion"), 1500),
            "result": "",
            "reason": "",
        }
        for index, row in enumerate(rows[:_MAX_ITEMS], 1)
    ]


def load_review(ws) -> Optional[Dict[str, Any]]:
    try:
        data = json.loads(ws.read_text(ws.plan_review_json_path) or "null")
    except json.JSONDecodeError:
        return None
    return data if isinstance(data, dict) else None


def counts(review: Dict[str, Any]) -> Dict[str, int]:
    out = {key: 0 for key in RESULT_LABELS}
    for item in review.get("items") or []:
        if item.get("result") in out:
            out[item["result"]] += 1
    return out


def summary_line(review: Optional[Dict[str, Any]]) -> str:
    if not review:
        return ""
    who = "、".join(
        f"{r['label']} {r['count']} 条" if r["status"] == "ok" else f"{r['label']} 没跑成"
        for r in review["reviewers"]
    )
    if not any(r["status"] == "ok" for r in review["reviewers"]):
        return f"方案复核：{who}，本方案未经复核"
    if not review["items"]:
        return f"方案复核：{who}，没有挑出问题"
    num = counts(review)
    if review.get("revise_error"):
        return f"方案复核：{who}，裁决未完成，保留原稿"
    summary = f"方案复核：{who}，待你判断 {num['ask_user']} 项"
    if num["unverified"]:
        summary += f"，技术待核实 {num['unverified']} 项"
    return summary


def notice(review: Optional[Dict[str, Any]]) -> str:
    """钉钉卡片里的复核摘要，只列需要用户判断的条目。"""
    if not review:
        return ""
    lines = [f"🔎 {summary_line(review)}"]
    pending = [i for i in review["items"] if i["result"] == "ask_user"]
    lines += [f"- {i['id']} {i.get('question', i['title'])[:150]}" for i in pending[:5]]
    if len(pending) > 5:
        lines.append(f"- 其余 {len(pending) - 5} 条见控制台")
    return "\n".join(lines)


def render_markdown(review: Dict[str, Any]) -> str:
    out = ["# 方案复核记录", "", summary_line(review), ""]
    if review.get("summary"):
        out += [review["summary"], ""]
    for r in review["reviewers"]:
        model = f" / {r['model']}" if r["model"] else ""
        state = f"提出 {r['count']} 条" if r["status"] == "ok" else f"没跑成：{r['error']}"
        out.append(f"- {r['label']}（{r['engine']}{model}）：{state}")
    if review["revise_error"]:
        out.append(f"- 改稿没完成：{review['revise_error']}。方案保持复核前的内容。")
    for key in RESULT_LABELS:
        rows = [i for i in review["items"] if i["result"] == key]
        if not rows:
            continue
        out += ["", f"## {RESULT_LABELS[key]}（{len(rows)}）"]
        for i in rows:
            out += ["", f"### {i['id']} [{i['level']}] {i['title']}", ""]
            for name, field in (
                ("需要决定", "question"), ("合并至", "duplicate_of"),
                ("依据", "evidence"), ("会出问题的场景", "scenario"),
                ("复核建议", "suggestion"), (f"{review['author']} 的核实结论", "reason"),
            ):
                if i.get(field):
                    out.append(f"- **{name}**：{i[field]}")
    return "\n".join(out) + "\n"


def _cancelled(runner, task_id: int) -> bool:
    event = runner._get_cancel_event(task_id)
    return bool(event and event.is_set())


def _finish(runner, run_id: int, status: str, summary: str, result=None) -> None:
    extra = {}
    if result is not None:
        extra = dict(
            command=result.command_display, session_id=result.session_id,
            cost_usd=result.cost_usd, duration_ms=result.duration_ms,
            denials=result.permission_denials,
        )
    code = 0 if status == "SUCCESS" else (getattr(result, "exit_code", 1) or 1)
    runner.db.finish_step_run(run_id, status=status, exit_code=code, summary=summary[:400], **extra)


def _engine_error(result) -> str:
    if result.cancelled:
        return "已被人工中止"
    if result.exit_code != 0:
        return result.error_summary or f"退出码 {result.exit_code}"
    quota = detect_quota_or_rate_limit_error(result.output_text)
    if quota:
        return f"额度或限流：{quota}"
    return "" if result.output_text.strip() else "没有返回内容"


def _review_once(runner, task, ws, repo_path: Path, cfg, label: str, prompt: str) -> Dict[str, Any]:
    out = {"label": label, "engine": cfg.engine, "model": cfg.model,
           "status": "failed", "error": "", "count": 0, "items": []}
    run_id = runner.db.create_step_run(
        task_id=task["id"], stage=STAGE, engine=cfg.engine, model=cfg.model
    )
    result = None
    try:
        _, result = runner._execute_ai_step(
            task_id=task["id"], stage=STAGE, eng_cfg=cfg, prompt=prompt,
            repo_path=repo_path, task=task, workspace=ws, existing_run_id=run_id,
        )
        out["error"] = _engine_error(result)
        if not out["error"]:
            out["items"] = _to_items(label, result.output_text)
            out["status"], out["count"] = "ok", len(out["items"])
    except Exception as exc:  # 单家失败只降级，不能带垮方案
        out["error"] = str(exc)
    out["error"] = out["error"][:300]
    ok = out["status"] == "ok"
    _finish(runner, run_id, "SUCCESS" if ok else "FAILED",
            f"复核方案，提出 {out['count']} 条意见" if ok else out["error"], result)
    return out


def _decisions(items: list[dict], rows: list) -> list[dict]:
    """仅接受原始编号和有依据的裁决。缺项、冲突、无效引用均不得算作已处理。"""
    by_id = {i["id"]: [] for i in items}
    for row in rows:
        if isinstance(row, dict) and str(row.get("id")) in by_id:
            by_id[str(row["id"])].append(row)
    resolved = {}
    questions = {}
    for item in items:
        key = item["id"]
        row = by_id[key][0] if len(by_id[key]) == 1 else {}
        result = str(row.get("result", ""))
        reason = _clip(row.get("reason"), 2000)
        entry = resolved[key] = dict(item, result="unverified", reason=reason or "缺少明确的核实依据，风险尚未排除。")
        if not reason or result not in RESULT_LABELS:
            continue
        if result == "ask_user":
            question = _clip(row.get("question"), 500) if isinstance(row.get("question"), str) else ""
            canonical = re.sub(r"\s+", "", question).rstrip("？?")
            if row.get("kind") not in ("business", "scope", "irreversible") or not canonical:
                continue
            if canonical in questions:
                entry.update(result="duplicate", duplicate_of=questions[canonical])
                continue
            questions[canonical] = key
            entry.update(kind=row["kind"], question=question)
        if result == "duplicate":
            entry["duplicate_of"] = _clip(row.get("duplicate_of"), 80)
        entry["result"] = result
    primary = {key for key, entry in resolved.items() if entry["result"] != "duplicate"}
    for entry in resolved.values():
        if entry["result"] == "duplicate" and entry["duplicate_of"] not in primary:
            entry.update(result="unverified", reason="合并目标缺失或存在重复引用，需重新核实。")
            entry.pop("duplicate_of")
    return list(resolved.values())


def _apply_markdown(ws, draft: str, plan: str, revision: dict, projects: list[str]) -> bool:
    """普通方案保留验收编号、目标仓库，必要时联动更新需求解读。"""
    from mt_pipeline.case_revision import _replace

    if "#" not in plan or len(body(plan)) < len(body(draft)) * 0.6:
        raise ValueError("返回的方案不完整")
    if body(plan) == body(draft):
        raise ValueError("说要改方案，但方案内容没有变化")
    if not {c["id"] for c in rework.plan_cases(draft)} <= {c["id"] for c in rework.plan_cases(plan)}:
        raise ValueError("复核遗漏原有验收编号")
    if parse_target_projects_from_plan(draft, projects) != parse_target_projects_from_plan(plan, projects):
        raise ValueError("自动复核不能改变目标仓库")
    if not isinstance(revision, dict) or revision.keys() - {"requirement"}:
        raise ValueError("需求修订格式不正确")
    if revision and (not isinstance(revision["requirement"], str) or not requirement_sync.complete(revision["requirement"])):
        raise ValueError("需求修订缺少完整解读或流程图")
    try:
        ws.write_text(ws.plan_path, plan.strip() + "\n", stamp_updated_at=True)
        if revision:
            _replace(ws.requirement_path, revision["requirement"].strip() + "\n")
    except Exception:
        _replace(ws.plan_path, draft)
        raise
    return bool(revision)


def _revise(runner, task, ws, repo_path: Path, author_cfg, session_id: str,
            review: Dict[str, Any], draft: str) -> Dict[str, str]:
    """作者一次查证全部意见。校验和发布成功后才记录采纳结论。"""
    spec = openspec_flow.enabled(task)
    if spec:
        if author_cfg.engine not in ("codex", "mock"):
            raise ValueError("OpenSpec 仅支持 Codex 只读裁决")
        author_cfg = author_cfg.model_copy(update={"readonly": True, "extra_args": []})
        draft = openspec_flow.read(task, ws).model_dump_json()
    prompt = build_plan_revise_prompt(
        workspace=ws, plan_md=draft, openspec=spec, findings=[
            {k: i[k] for k in ("id", "level", "title", "evidence", "scenario", "suggestion")}
            for i in review["items"]
        ],
    )

    def call(sid: Optional[str]):
        run_id = runner.db.create_step_run(
            task_id=task["id"], stage="analyze", engine=author_cfg.engine, model=author_cfg.model
        )
        try:
            _, res = runner._execute_ai_step(
                task_id=task["id"], stage="analyze", eng_cfg=author_cfg, prompt=prompt,
                repo_path=repo_path, task=task, workspace=ws,
                resume_session_id=sid, existing_run_id=run_id,
            )
        except Exception as exc:
            _finish(runner, run_id, "FAILED", str(exc))
            raise
        return run_id, res

    run_id, result = call(session_id or None)
    if session_id and result.exit_code != 0 and is_missing_session_error(
        f"{result.error_summary}\n{result.output_text}"
    ):
        _finish(runner, run_id, "FAILED", "原会话已失效，改用新会话处理复核意见", result)
        runner._clear_stage_session(task["id"], "analyze")
        run_id, result = call(None)

    try:
        error = _engine_error(result)
        if error or _cancelled(runner, task["id"]):
            raise ValueError(error or "已被人工中止")
        payload = _payload(result.output_text, "decisions")
        if not payload or not payload["decisions"]:
            raise ValueError("没有按格式逐条给出核实结论")
        items = _decisions(review["items"], payload["decisions"])
        text = _BLOCK.sub("", result.output_text)
        reply, plan = split_chat_reply_and_plan(text)
        if CHAT_REPLY_START in plan:
            plan = ""
        # 普通分析的兜底文案会声称方案已更新，缺少裁决摘要时不能用它冒充结论。
        summary = _clip("\n".join(reply.splitlines()[:5]), 500) if CHAT_REPLY_START in text else ""
        if any(i["result"] == "adopted" for i in items):
            revision = payload.get("revision", {})
            if spec:
                review["spec_version"] = openspec_flow.apply_review(runner, task, ws, revision, summary)
            else:
                review["requirement_updated"] = _apply_markdown(
                    ws, draft, plan, revision, known_project_names(runner.config))
        review.update(items=items, summary=summary)
    except Exception as exc:
        _finish(runner, run_id, "FAILED", str(exc), result)
        raise
    _finish(runner, run_id, "SUCCESS", summary_line(review), result)
    return {"reply": summary, "session_id": result.session_id}


def run_plan_review(runner, task: Dict[str, Any], ws, repo_path: Path, *,
                    author_cfg: StageEngineConfig, session_id: str, trigger: str) -> Optional[Dict[str, Any]]:
    """跑一轮复核。没配复核引擎返回 None，否则返回复核记录，reply 与 session_id 只供本次使用。"""
    reviewers = pick_reviewers(runner.config, author_cfg.engine)
    if not reviewers:
        return None
    task_id = task["id"]
    labels: List[str] = []
    for cfg in reviewers:
        name = engine_label(cfg.engine)
        labels.append(name if name not in labels else f"{name}{len(labels) + 1}")
    draft = ws.read_text(ws.plan_path)
    prompt = build_plan_review_prompt(
        config=runner.config, task=task, workspace=ws, repo_path=repo_path,
        plan_md=draft, previous=(load_review(ws) or {}).get("items") or [],
    )
    runner.db.add_event(
        task_id, "PLAN_REVIEW_STARTED", f"{'、'.join(labels)} 开始复核方案（只读，互相看不到对方的意见）"
    )
    ignored = runner.config.git.ignored_untracked
    before = snapshot_dirty_fingerprint(repo_path, ignored)
    with ThreadPoolExecutor(max_workers=len(reviewers)) as pool:
        results = list(pool.map(
            lambda pair: _review_once(runner, task, ws, repo_path, pair[0], pair[1], prompt),
            zip(reviewers, labels),
        ))
    items = [item for r in results for item in r.pop("items")]
    review: Dict[str, Any] = {
        "created_at": utc_now_iso(), "trigger": trigger,
        "author": engine_label(author_cfg.engine), "reviewers": results,
        "items": items, "revise_error": "", "plan_hash": "",
    }
    outcome = {"reply": "", "session_id": session_id}
    spec = openspec_flow.current(task)
    if spec:
        review["spec_version"] = spec["version"]
    if items:
        try:
            if _cancelled(runner, task_id):
                raise RuntimeError("已被人工中止")
            outcome = _revise(runner, task, ws, repo_path, author_cfg, session_id, review, draft)
        except Exception as exc:
            review["revise_error"] = str(exc)[:300] or "裁决异常"
            for item in items:
                item.update(result="unverified", reason="裁决未完成，未排除原始意见中的风险。")
    # 普通模式兼容老引擎自行写稿。OpenSpec 只能经版本发布切换阅读稿。
    if spec:
        openspec_flow.read(runner.db.get_task(task_id), ws)
    elif not counts(review)["adopted"] and body(ws.read_text(ws.plan_path)) != body(draft):
        ws.write_text(ws.plan_path, draft, stamp_updated_at=False)
    if snapshot_dirty_fingerprint(repo_path, ignored) != before:
        runner.db.add_event(task_id, "READONLY_WARN", "方案复核期间仓库文件出现变化，请核实")

    review["plan_hash"] = version(ws.read_text(ws.plan_path))
    ws.write_text(ws.plan_review_json_path, json.dumps(review, ensure_ascii=False, indent=2))
    ws.write_text(ws.plan_review_path, render_markdown(review))
    runner.db.add_event(task_id, "PLAN_REVIEW_DONE", summary_line(review), {"counts": counts(review)})
    return {**review, "reply": outcome["reply"], "session_id": outcome["session_id"]}
