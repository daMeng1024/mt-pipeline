"""方案复核：作者引擎出稿后，另外两家并行只读挑问题，作者逐条核实并改稿，拿不准的留给用户判断。

复核只是给方案加一道检查，任何一步失败都保留原方案并写明原因，不阻断闸门 A。
"""

from __future__ import annotations

import json
import re
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Dict, List, Optional

from mt_pipeline.config import AppConfig, StageEngineConfig
from mt_pipeline.db import utc_now_iso
from mt_pipeline.engines import detect_quota_or_rate_limit_error, is_missing_session_error
from mt_pipeline.gates import snapshot_dirty_fingerprint
from mt_pipeline.prompts import (
    CHAT_REPLY_START,
    build_plan_review_prompt,
    build_plan_revise_prompt,
    split_chat_reply_and_plan,
)
from mt_pipeline.requirement_sync import body, version

STAGE = "plan_review"
RESULT_LABELS = {"adopted": "已改进方案", "rejected": "核实后不成立", "ask_user": "待你判断"}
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


def parse_block(text: str, key: str) -> Optional[List[Dict[str, Any]]]:
    """取最后一个合法的 plan-review-json 代码块。没有合法块返回 None，区别于「没发现问题」的空列表。"""
    for match in reversed(list(_BLOCK.finditer(text or ""))):
        try:
            data = json.loads(match.group(1))
        except json.JSONDecodeError:
            continue
        if isinstance(data, dict) and isinstance(data.get(key), list):
            return [row for row in data[key] if isinstance(row, dict)]
    return None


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
    return f"方案复核：{who} → " + " · ".join(
        f"{label} {num[key]}" for key, label in RESULT_LABELS.items() if num[key]
    )


def notice(review: Optional[Dict[str, Any]]) -> str:
    """钉钉卡片里的复核摘要，只列需要用户判断的条目。"""
    if not review:
        return ""
    lines = [f"🔎 {summary_line(review)}"]
    pending = [i for i in review["items"] if i["result"] == "ask_user"]
    lines += [f"- {i['id']} {i['title'][:100]}" for i in pending[:5]]
    if len(pending) > 5:
        lines.append(f"- 其余 {len(pending) - 5} 条见控制台")
    return "\n".join(lines)


def render_markdown(review: Dict[str, Any]) -> str:
    out = ["# 方案复核记录", "", summary_line(review), ""]
    for r in review["reviewers"]:
        model = f" / {r['model']}" if r["model"] else ""
        state = f"提出 {r['count']} 条" if r["status"] == "ok" else f"没跑成：{r['error']}"
        out.append(f"- {r['label']}（{r['engine']}{model}）：{state}")
    if review["revise_error"]:
        out.append(f"- 改稿没完成：{review['revise_error']}。方案保持复核前的内容。")
    for key in ("ask_user", "adopted", "rejected"):
        rows = [i for i in review["items"] if i["result"] == key]
        if not rows:
            continue
        out += ["", f"## {RESULT_LABELS[key]}（{len(rows)}）"]
        for i in rows:
            out += ["", f"### {i['id']} [{i['level']}] {i['title']}", ""]
            for name, field in (
                ("依据", "evidence"), ("会出问题的场景", "scenario"),
                ("复核建议", "suggestion"), (f"{review['author']} 的核实结论", "reason"),
            ):
                if i[field]:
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


def _revise(runner, task, ws, repo_path: Path, author_cfg, session_id: str,
            review: Dict[str, Any], draft: str) -> Dict[str, str]:
    """作者逐条核实并改稿，结果写回 review['items']。返回改稿正文、聊天回复和会话 ID，失败则抛异常。"""
    prompt = build_plan_revise_prompt(
        workspace=ws, plan_md=draft, findings=[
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

    error = _engine_error(result)
    decisions = parse_block(result.output_text, "decisions")
    if not error and decisions is None:
        error = "没有按格式逐条给出核实结论"
    reply, plan = split_chat_reply_and_plan(_BLOCK.sub("", result.output_text))
    if CHAT_REPLY_START in plan:
        plan = ""  # 只有聊天回复，没有附方案
    by_id = {str(d.get("id") or "").strip(): d for d in decisions or []}
    adopted = any(d.get("result") == "adopted" for d in by_id.values())
    if not adopted:
        plan = ""  # 一条都没采纳就不该动方案
    elif not error:
        # 改稿应是完整方案。明显变短多半只写了改动片段，覆盖会丢内容。
        if "#" not in plan or len(body(plan)) < len(body(draft)) * 0.6:
            error = "返回的方案不完整"
        elif body(plan) == body(draft):
            error = "说要改方案，但方案内容没有变化"
    if error:
        _finish(runner, run_id, "FAILED", error, result)
        raise RuntimeError(error)

    for item in review["items"]:
        row = by_id.get(item["id"]) or {}
        item["reason"] = _clip(row.get("reason"), 2000)
        item["result"] = row.get("result") if row.get("result") in RESULT_LABELS else "ask_user"
        if not row:
            item["reason"] = f"{review['author']} 没有回应这一条，请你看一下。"
    _finish(runner, run_id, "SUCCESS", summary_line(review), result)
    return {"plan": plan.strip(), "reply": reply, "session_id": result.session_id}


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
    outcome = {"plan": "", "reply": "", "session_id": session_id}
    spec = (task.get("extra_context") or {}).get("openspec")
    if spec:
        from mt_pipeline.openspec_flow import read
        read(task, ws)
        review["spec_version"] = spec["version"]
        for item in items:
            item.update(result="ask_user", reason="请核对后将采纳的意见带入「更新方案」")
    elif items:
        try:
            if _cancelled(runner, task_id):
                raise RuntimeError("已被人工中止")
            outcome = _revise(runner, task, ws, repo_path, author_cfg, session_id, review, draft)
        except Exception as exc:
            review["revise_error"] = str(exc)[:300]
            for item in items:
                item["result"] = "ask_user"
                item["reason"] = f"{review['author']} 没能处理这一条，请你看一下。"
    # 引擎可能自己写过 plan.md，这里统一以核对过的内容为准。
    final = f"{outcome['plan']}\n" if outcome["plan"] else draft
    if body(ws.read_text(ws.plan_path)) != body(final):
        ws.write_text(ws.plan_path, final, stamp_updated_at=True if outcome["plan"] else False)
    if snapshot_dirty_fingerprint(repo_path, ignored) != before:
        runner.db.add_event(task_id, "READONLY_WARN", "方案复核期间仓库文件出现变化，请核实")

    review["plan_hash"] = version(ws.read_text(ws.plan_path))
    ws.write_text(ws.plan_review_json_path, json.dumps(review, ensure_ascii=False, indent=2))
    ws.write_text(ws.plan_review_path, render_markdown(review))
    runner.db.add_event(task_id, "PLAN_REVIEW_DONE", summary_line(review), {"counts": counts(review)})
    return {**review, "reply": outcome["reply"], "session_id": outcome["session_id"]}
