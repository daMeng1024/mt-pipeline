"""多引擎无头执行器：支持 Session 续聊、结构化 events.jsonl 轨迹、成本提取、权限拦截检测与可中止执行。"""

from __future__ import annotations

import json
import os
import re
import shlex
import subprocess
import tempfile
import threading
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

from mt_pipeline.codex_cli import CodexStream
from mt_pipeline.config import (
    DEFAULT_CLAUDE_READONLY_TOOLS,
    DEFAULT_CLAUDE_WRITE_TOOLS,
    StageEngineConfig,
)
from mt_pipeline.trace import TraceWriter
from mt_pipeline.workspace import TaskWorkspace


@dataclass
class EngineResult:
    exit_code: int
    output_text: str
    command_display: str
    log_path: str
    trace_path: str = ""
    session_id: str = ""
    cost_usd: float = 0.0
    raw_session_cost_usd: float = 0.0
    duration_ms: int = 0
    error_summary: str = ""
    cancelled: bool = False
    permission_denials: List[str] = field(default_factory=list)
    tool_calls: int = 0
    budget_exceeded: bool = False
    fuse_reason: str = ""
    assistant_chunks: List[str] = field(default_factory=list)
    # Codex 超时或熔断前写过的文字，只供人查看，不能当阶段产物
    partial_text: str = ""


@dataclass
class TupleCommand:
    cmd: List[str]
    display: str
    engine: str


_QUOTA_ERROR_PATTERNS = (
    re.compile(r"you['’]?ve hit your [^\n]{0,40}limit", re.IGNORECASE),
    re.compile(r"hit your (?:usage |5-hour |weekly |daily )?limit", re.IGNORECASE),
    re.compile(r"credit balance is too low", re.IGNORECASE),
    re.compile(r"\b(?:insufficient_quota|rate_limit_error|overloaded_error)\b", re.IGNORECASE),
    re.compile(r"quota exceeded|too many requests|resource_exhausted", re.IGNORECASE),
)


def detect_quota_or_rate_limit_error(text: str) -> str:
    """检测 AI CLI 在退出码为 0 时直接输出的限额/限流报错短文本，防止误覆盖已有方案/报告。"""
    s = (text or "").strip()
    if not s or len(s) > 600:
        return ""
    # 正经 Markdown 文档包含章节标题时不做误杀
    if re.search(r"(?m)^#{1,3}\s+", s):
        return ""
    for pat in _QUOTA_ERROR_PATTERNS:
        if pat.search(s):
            return s[:240]
    return ""


_AGY_TRANSIENT_ERR_KEYWORDS = (
    "loadcodeassist",
    "eligibility check failed",
    ": eof",
    "unexpected eof",
    "connection reset by peer",
    "tls handshake timeout",
)
_AGY_TRANSIENT_RETRY_DELAYS_SEC = (5, 10, 20, 30)

_MISSING_SESSION_PATTERNS = (
    re.compile(r"conversation\s+[\"']?[^\"'\n]+[\"']?\s+not\s+found", re.IGNORECASE),
    re.compile(r"no\s+conversation\s+found", re.IGNORECASE),
    re.compile(r"thread .*?not found|no rollout found for thread|could not find (?:session|thread)", re.IGNORECASE),
    re.compile(r"session\s+[\"']?[^\"'\n]+[\"']?\s+not\s+found", re.IGNORECASE),
)


def _is_agy_transient_err_text(text: str) -> bool:
    low = (text or "").lower()
    return any(k in low for k in _AGY_TRANSIENT_ERR_KEYWORDS)


def is_missing_session_error(text: str) -> bool:
    """检测 AI CLI 续聊时因会话不存在/跨引擎不兼容导致的失败错误。"""
    s = (text or "").strip()
    if not s:
        return False
    return any(pat.search(s) for pat in _MISSING_SESSION_PATTERNS)


def _ts() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def format_takeover_command(engine: str, repo_path: str | Path, session_id: str) -> str:
    """生成可供用户一键复制到终端接管原会话的命令。"""
    if not session_id:
        return ""
    eng = (engine or "").lower()
    cwd_q = shlex.quote(str(repo_path))
    sid_q = shlex.quote(session_id)
    if eng == "claude":
        return f"cd {cwd_q} && claude --resume {sid_q}"
    if eng == "agy":
        return f"cd {cwd_q} && agy --conversation {sid_q}"
    if eng == "codex":
        return f"cd {cwd_q} && codex resume {sid_q}"
    return ""


def build_engine_command(
    engine_cfg: StageEngineConfig,
    *,
    prompt: str,
    cwd: Path,
    add_dirs: Optional[List[Path]] = None,
    resume_session_id: Optional[str] = None,
    prior_session_cost_usd: float = 0.0,
) -> TupleCommand:
    """根据引擎类型拼装实测可用的无头命令（含工具授权、跨目录授权与会话续聊）。"""
    eng = (engine_cfg.engine or "claude").strip().lower()
    extra = list(engine_cfg.extra_args or [])
    effort = (engine_cfg.effort or "").strip().lower()
    if effort and not re.fullmatch(r"[a-z]+", effort):
        effort = ""  # 只接受纯字母级别名，防止参数注入
    extra_dirs = [str(d) for d in (add_dirs or []) if d]

    if eng == "claude":
        cmd = ["claude", "-p", prompt]
        if resume_session_id:
            cmd.extend(["--resume", resume_session_id])
        cmd.extend(["--output-format", "stream-json", "--verbose"])
        if engine_cfg.model:
            cmd.extend(["--model", engine_cfg.model])
        if effort:
            cmd.extend(["--effort", effort])
        if engine_cfg.max_budget_usd and engine_cfg.max_budget_usd > 0:
            # Claude --resume 时 --max-budget-usd 按整个会话累计费用计算，必须加上此前水位，否则第 2 轮启动即秒熔断
            cli_budget = (
                float(prior_session_cost_usd) + float(engine_cfg.max_budget_usd)
                if resume_session_id and prior_session_cost_usd > 0
                else float(engine_cfg.max_budget_usd)
            )
            cmd.extend(["--max-budget-usd", f"{cli_budget:.4g}"])
        if engine_cfg.readonly:
            tools = engine_cfg.allowed_tools or DEFAULT_CLAUDE_READONLY_TOOLS
            cmd.extend(
                [
                    "--permission-mode",
                    "plan",
                    "--allowedTools",
                    tools,
                    "--disallowedTools",
                    "ExitPlanMode,EnterPlanMode",
                ]
            )
        else:
            tools = engine_cfg.allowed_tools or DEFAULT_CLAUDE_WRITE_TOOLS
            cmd.extend(["--permission-mode", "acceptEdits", "--allowedTools", tools])
        for d in extra_dirs:
            cmd.extend(["--add-dir", d])
        cmd.extend(extra)
        display = _redact_prompt_in_cmd(cmd, prompt_idx=2)
        return TupleCommand(cmd=cmd, display=display, engine=eng)

    if eng == "agy":
        cmd = ["agy"]
        if resume_session_id:
            cmd.extend(["--conversation", resume_session_id])
        if engine_cfg.model:
            cmd.extend(["--model", engine_cfg.model])
        if effort:
            cmd.extend(["--effort", effort])
        cmd.extend(["--mode", "plan" if engine_cfg.readonly else "auto"])
        cmd.append("--dangerously-skip-permissions")
        for d in extra_dirs:
            cmd.extend(["--add-dir", d])
        cmd.extend(["--output-format", "stream-json"])
        cmd.extend(extra)
        cmd.extend(["--print", prompt])
        display = _redact_prompt_in_cmd(cmd, prompt_idx=len(cmd) - 1)
        return TupleCommand(cmd=cmd, display=display, engine=eng)

    if eng == "codex":
        # -C / --sandbox / --add-dir 是 exec 父命令参数，续聊也必须显式带上。
        cmd = ["codex", "exec", "-C", str(cwd.resolve()), "--sandbox",
               "read-only" if engine_cfg.readonly else "workspace-write"]
        if not engine_cfg.readonly:
            for d in dict.fromkeys(Path(d).resolve() for d in extra_dirs):
                if d != cwd.resolve():
                    cmd.extend(["--add-dir", str(d)])
        if resume_session_id:
            cmd.append("resume")
        cmd.append("--json")
        if not (cwd / ".git").exists():
            cmd.append("--skip-git-repo-check")
        if engine_cfg.model:
            cmd.extend(["-m", engine_cfg.model])
        if effort:
            cmd.extend(["-c", f"model_reasoning_effort={effort}"])
        cmd.extend(extra)
        if resume_session_id:
            cmd.append(resume_session_id)
        cmd.append("-")
        return TupleCommand(cmd=cmd, display=shlex.join(cmd), engine=eng)

    if eng == "mock":
        return TupleCommand(cmd=["mock"], display="mock-engine", engine="mock")

    raise ValueError(
        f"不支持的引擎类型: {engine_cfg.engine}（可选: claude / agy / codex / mock）"
    )


@contextmanager
def engine_stdin(engine: str, prompt: str):
    """Codex 从匿名文件读取长提示词，避免参数长度限制和进程列表泄露。"""
    if engine != "codex":
        yield subprocess.DEVNULL
        return
    with tempfile.TemporaryFile(mode="w+", encoding="utf-8") as stream:
        stream.write(prompt)
        stream.seek(0)
        yield stream


def _redact_prompt_in_cmd(cmd: List[str], prompt_idx: int) -> str:
    shown = list(cmd)
    if 0 <= prompt_idx < len(shown):
        shown[prompt_idx] = f"<prompt:{len(shown[prompt_idx])}chars>"
    return " ".join(shlex.quote(x) for x in shown)


def _shorten_path_for_log(raw: str) -> str:
    s = str(raw or "").strip()
    if len(s) <= 55:
        return s
    parts = [p for p in s.replace("\\", "/").split("/") if p]
    if len(parts) >= 4:
        return "…/" + "/".join(parts[-3:])
    return s[:90]


def _detect_command_context_tag(cmd_text: str) -> str:
    """根据命令特征自动识别当前测试/操作场景标签（通用关键词，不含敏感硬编码）。"""
    low = (cmd_text or "").lower()
    if any(k in low for k in ("adb ", "/adb", "adb\t", "screencap", "uiautomator", "am start", "pm install", "logcat")):
        if "dt50" in low:
            return "[PDA真机 · DT50] "
        if "dt40" in low:
            return "[PDA真机 · DT40] "
        return "[PDA真机] "
    if any(k in low for k in ("playwright", "chromium", "chrome", "puppeteer", "selenium")):
        return "[PC浏览器] "
    if any(k in low for k in ("trade-cloud-local", "systemctl --user", "127.0.0.1:", "localhost:", "curl ")):
        return "[本地服务/接口] "
    if any(k in low for k in ("gradlew", "mvn ", "pytest", "npm run", "pnpm ")):
        return "[构建/单测] "
    return ""


def _summarize_tool_input(inp: Any) -> str:
    if not isinstance(inp, dict):
        return str(inp)[:90]
    # 1. update_focus：直接提炼当前焦点
    if inp.get("focus") and isinstance(inp.get("focus"), str):
        return f"🎯 {inp['focus'].strip()[:110]}"
    # 2. update_steps：统计完成进度并提取正在执行的步骤（避免截断在已完成的旧步骤上）
    steps = inp.get("steps")
    if isinstance(steps, list) and steps:
        total = len(steps)
        done = sum(1 for s in steps if isinstance(s, dict) and s.get("status") == "done")
        active = [
            str(s.get("title") or "").strip()
            for s in steps
            if isinstance(s, dict) and s.get("status") == "in_progress" and s.get("title")
        ]
        if active:
            return f"进度 {done}/{total} · 正在：{' / '.join(active)[:95]}"
        if done == total:
            return f"进度 {done}/{total} · 全部完成"
        pending = [
            str(s.get("title") or "").strip()
            for s in steps
            if isinstance(s, dict) and s.get("status") == "pending" and s.get("title")
        ]
        if pending:
            return f"进度 {done}/{total} · 下一步：{pending[0][:85]}"
    # 3. 命令类工具：优先 toolSummary / description，再拼命令场景标签与首行简摘
    cmd_val = str(inp.get("CommandLine") or inp.get("command") or "").strip()
    summary_val = str(inp.get("toolSummary") or inp.get("description") or "").strip()
    if summary_val or cmd_val:
        tag = _detect_command_context_tag(f"{summary_val}\n{cmd_val}")
        if summary_val:
            return f"{tag}{summary_val[:100]}"
        first_cmd = " ".join(cmd_val.splitlines()[:2]).strip()
        return f"{tag}command={first_cmd[:90]}" if "command" in inp else f"{tag}CommandLine={first_cmd[:90]}"
    # 4. 文件路径类工具：超长路径自动压缩至末尾 3 段
    for k in ("file_path", "Path", "path", "TargetFile", "SearchPath"):
        if inp.get(k):
            return f"{k}={_shorten_path_for_log(str(inp[k]))}"
    for k in ("pattern", "Pattern", "query", "Query", "symbol", "url", "Url"):
        if inp.get(k):
            return f"{k}={str(inp[k])[:90]}"
    raw = json.dumps(inp, ensure_ascii=False)
    return raw[:90]


def _format_denials(obj: Dict[str, Any]) -> List[str]:
    denials: List[str] = []
    p_list = obj.get("permission_denials")
    if isinstance(p_list, list):
        for item in p_list:
            if not isinstance(item, dict):
                continue
            tname = item.get("tool_name") or item.get("tool") or "Tool"
            detail = _summarize_tool_input(item.get("tool_input"))
            denials.append(f"{tname}({detail})")
    a_list = obj.get("denied_actions")
    if isinstance(a_list, list):
        for item in a_list:
            if not isinstance(item, dict):
                continue
            name = item.get("display_name") or item.get("action") or "Action"
            denials.append(f"agy:{name}")
    return denials


def parse_stream_line(engine: str, line: str, codex: Optional[CodexStream] = None) -> Dict[str, Any]:
    """解析单行流式/JSON输出，返回结构化轨迹事件与元数据。"""
    s = line.strip()
    if not s:
        return {}

    if engine == "codex":
        return (codex or CodexStream()).feed(s)
    if engine in ("claude", "agy"):
        try:
            obj = json.loads(s)
        except json.JSONDecodeError:
            return {"log_line": s[:400], "progress": s[:120], "trace_kind": "stderr"}

        if not isinstance(obj, dict):
            return {"log_line": s[:400]}

        ev_type = str(obj.get("type") or obj.get("event") or "").lower()
        denials = _format_denials(obj)
        nested_res = obj.get("result") if isinstance(obj.get("result"), dict) else None
        nested_step = obj.get("step_update") if isinstance(obj.get("step_update"), dict) else None
        if nested_res and not denials:
            denials = _format_denials(nested_res)
        session_id = str(
            obj.get("session_id")
            or obj.get("conversation_id")
            or (nested_res.get("conversation_id") if nested_res else "")
            or (nested_step.get("conversation_id") if nested_step else "")
            or ""
        )
        cost_usd = float(obj.get("total_cost_usd") or 0.0)
        base_meta: Dict[str, Any] = {}
        if session_id:
            base_meta["session_id"] = session_id
        if cost_usd > 0:
            base_meta["cost_usd"] = cost_usd
        if denials:
            base_meta["denials"] = denials

        # AGY stream-json: {"event":"init", "conversation_id":..., "init":{...}}
        if ev_type == "init" and isinstance(obj.get("init"), dict):
            init_obj = obj["init"]
            mode_tag = init_obj.get("permission_mode") or ""
            note = f"agy 会话已就绪{f' ({mode_tag})' if mode_tag else ''}"
            return {
                **base_meta,
                "progress": note,
                "log_line": f"[系统] {note}",
                "trace_kind": "system",
            }

        # AGY stream-json: {"event":"step_update", "step_update":{...}}
        if ev_type == "step_update" and nested_step is not None:
            st_type = str(nested_step.get("step_type") or "").strip()
            st_state = str(nested_step.get("state") or "").upper()
            st_low = st_type.lower()
            if st_low in ("user_input", "system_message", ""):
                return base_meta
            if st_low == "agent_response":
                delta = str(nested_step.get("text_delta") or "")
                if st_state == "DONE":
                    dur = nested_step.get("duration_seconds")
                    usage = nested_step.get("usage") if isinstance(nested_step.get("usage"), dict) else {}
                    out_tok = int(usage.get("output_tokens") or 0)
                    meta_parts = []
                    if dur:
                        meta_parts.append(f"{float(dur):.1f}s")
                    if out_tok > 0:
                        meta_parts.append(f"out={out_tok} tok")
                    meta_txt = f" ({', '.join(meta_parts)})" if meta_parts else ""
                    # 不覆盖顶部「当前动态」，保留最近一条有意义的焦点/步骤/工具动作
                    return {
                        **base_meta,
                        "log_line": f"[AI] agy 完成本轮思考/决策{meta_txt}",
                        "trace_kind": "ai_text",
                    }
                if delta.strip():
                    return {
                        **base_meta,
                        "progress": f"agy 输出中: {delta.strip()[:90]}",
                    }
                return base_meta
            # 其余 step_type（主要是 step_type="tool"，附带 tool_name + tool_info.parameters / output）
            t_info = nested_step.get("tool_info") if isinstance(nested_step.get("tool_info"), dict) else {}
            t_name = str(
                nested_step.get("tool_name")
                or t_info.get("name")
                or st_type
            ).strip()
            t_params = t_info.get("parameters") or t_info.get("input") or t_info.get("args")
            if t_params:
                param_summary = _summarize_tool_input(t_params)
            else:
                fallback_detail = (
                    nested_step.get("summary")
                    or nested_step.get("command")
                    or nested_step.get("path")
                    or nested_step.get("file_path")
                    or nested_step.get("query")
                    or ""
                )
                param_summary = str(fallback_detail)[:90]
            # 对 update_focus / update_steps 给出高亮人话展示，不包在冗长的函数名括号里
            if t_name == "update_focus" and param_summary:
                if st_state == "DONE":
                    return base_meta
                return {
                    **base_meta,
                    "progress": param_summary[:120],
                    "log_line": f"[进度] {param_summary[:280]}",
                    "trace_kind": "system",
                }
            if t_name == "update_steps" and param_summary:
                if st_state == "DONE":
                    return base_meta
                return {
                    **base_meta,
                    "progress": f"📋 {param_summary[:115]}",
                    "log_line": f"[进度] 📋 {param_summary[:280]}",
                    "trace_kind": "system",
                }
            label = f"{t_name}({param_summary})" if param_summary else t_name
            if st_state == "DONE":
                dur = nested_step.get("duration_seconds")
                dur_txt = f" ({float(dur):.1f}s)" if dur else ""
                out_brief = str(t_info.get("output") or "").strip().splitlines()[0][:100] if t_info.get("output") else ""
                ret_text = f"{t_name} → {out_brief}{dur_txt}" if out_brief else f"{label}{dur_txt}"
                return {
                    **base_meta,
                    "log_line": f"[工具返回] {ret_text[:280]}",
                    "trace_kind": "tool_result",
                }
            return {
                **base_meta,
                "progress": param_summary[:120] if t_name in ("run_command", "Bash") and param_summary else f"调用工具: {label[:120]}",
                "log_line": f"[工具] {label[:300]}",
                "trace_kind": "tool_use",
            }

        # AGY stream-json final result: {"event":"result", "result":{"status":"SUCCESS","response":...}}
        if ev_type == "result" and nested_res is not None:
            if nested_res.get("error"):
                err = str(nested_res["error"])
                return {
                    **base_meta,
                    "log_line": f"[错误] {err[:300]}",
                    "progress": f"错误: {err[:100]}",
                    "is_eof_err": _is_agy_transient_err_text(err),
                    "trace_kind": "error",
                }
            text = str(nested_res.get("response") or "")
            dur = nested_res.get("duration_seconds")
            note = f"收到 agy 回复（{len(text)} 字符"
            if dur:
                note += f"，{float(dur):.1f}s"
            note += "）"
            if denials:
                note += f" ⚠️ 存在 {len(denials)} 项权限被拒"
            return {
                **base_meta,
                "final_text": text,
                "progress": (
                    f"⚠️ 有 {len(denials)} 项权限被拦截" if denials else "agy 输出已完成"
                ),
                "log_line": f"[完成] {note}",
                "trace_kind": "denial" if denials else "result",
            }

        # Claude result
        if ev_type == "result" and "result" in obj:
            text = str(obj.get("result") or "")
            note = f"收到最终回复（{len(text)} 字符"
            if cost_usd > 0:
                note += f"，本次费用 ${cost_usd:.3f}"
            note += "）"
            if denials:
                note += f" ⚠️ 存在 {len(denials)} 项权限被拒"
            return {
                **base_meta,
                "final_text": text,
                "progress": (
                    f"⚠️ 有 {len(denials)} 项权限被拦截"
                    if denials
                    else f"输出已完成（${cost_usd:.3f}）" if cost_usd > 0 else "输出已完成"
                ),
                "log_line": f"[完成] {note}",
                "trace_kind": "denial" if denials else "result",
            }

        # AGY result
        if obj.get("status") == "SUCCESS" and "response" in obj:
            text = str(obj.get("response") or "")
            dur = obj.get("duration_seconds")
            note = f"收到 agy 回复（{len(text)} 字符"
            if dur:
                note += f"，{float(dur):.1f}s"
            note += "）"
            if denials:
                note += f" ⚠️ 存在 {len(denials)} 项权限被拒"
            return {
                **base_meta,
                "final_text": text,
                "progress": (
                    f"⚠️ 有 {len(denials)} 项权限被拦截" if denials else "agy 输出已完成"
                ),
                "log_line": f"[完成] {note}",
                "trace_kind": "denial" if denials else "result",
            }

        if obj.get("error"):
            err = str(obj["error"])
            return {
                **base_meta,
                "log_line": f"[错误] {err[:300]}",
                "progress": f"错误: {err[:100]}",
                "is_eof_err": _is_agy_transient_err_text(err),
                "trace_kind": "error",
            }

        msg = obj.get("message")
        if isinstance(msg, dict) and isinstance(msg.get("content"), list):
            tool_notes = []
            text_chunks = []
            for blk in msg["content"]:
                if not isinstance(blk, dict):
                    continue
                btype = blk.get("type")
                if btype == "tool_use":
                    tname = blk.get("name") or "tool"
                    arg = _summarize_tool_input(blk.get("input"))
                    tool_notes.append(f"{tname}({arg})")
                elif btype == "text" and blk.get("text"):
                    text_chunks.append(str(blk["text"]))
            if tool_notes:
                joined = "；".join(tool_notes)
                return {
                    **base_meta,
                    "progress": f"调用工具: {joined[:120]}",
                    "log_line": f"[工具] {joined[:300]}",
                    "trace_kind": "tool_use",
                }
            if text_chunks:
                joined = "\n".join(text_chunks).strip()
                first_line = joined.splitlines()[0][:110] if joined else ""
                return {
                    **base_meta,
                    "assistant_text": joined,
                    "progress": f"输出: {first_line}",
                    "log_line": f"[AI] {first_line}",
                    "trace_kind": "ai_text",
                }

        if ev_type == "system":
            sub = obj.get("subtype") or "init"
            if sub == "thinking_tokens":
                return base_meta
            model = obj.get("model") or ""
            note = f"会话已就绪 ({sub}{', ' + model if model else ''})"
            return {
                **base_meta,
                "progress": note,
                "log_line": f"[系统] {note}",
                "trace_kind": "system",
            }

        if ev_type == "user":
            return {
                **base_meta,
                "log_line": "[工具返回] 已收到工具执行结果",
                "trace_kind": "tool_result",
            }

        if obj.get("text"):
            t = str(obj["text"]).strip()
            first_line = t.splitlines()[0][:110] if t else ""
            return {
                **base_meta,
                "assistant_text": t,
                "progress": f"输出: {first_line}",
                "log_line": f"[AI] {first_line}",
                "trace_kind": "ai_text",
            }
        return base_meta

    return {
        "assistant_text": s,
        "progress": s[:120],
        "log_line": s[:400],
        "trace_kind": "ai_text",
    }


def _extract_engine_text(engine: str, stdout: str) -> str:
    if engine == "codex":
        stream = CodexStream()
        final = ""
        for line in stdout.splitlines():
            event = stream.feed(line)
            if "final_text" in event:
                final = event["final_text"]
        return "" if stream.failure(0) else final
    raw = (stdout or "").strip()
    if not raw:
        return ""
    if engine in ("claude", "agy"):
        for candidate in (raw, raw.splitlines()[-1]):
            try:
                obj = json.loads(candidate)
                if isinstance(obj, dict):
                    if engine == "agy":
                        if isinstance(obj.get("result"), dict):
                            r_obj = obj["result"]
                            if r_obj.get("status") == "SUCCESS" and "response" in r_obj:
                                return str(r_obj["response"])
                            if "error" in r_obj:
                                return str(r_obj["error"])
                        if obj.get("status") == "SUCCESS" and "response" in obj:
                            return str(obj["response"])
                        if "error" in obj:
                            return str(obj["error"])
                    if "result" in obj:
                        return str(obj["result"])
                    if "response" in obj:
                        return str(obj["response"])
                    if "text" in obj:
                        return str(obj["text"])
            except json.JSONDecodeError:
                continue
    return raw


def _run_mock_stage(
    *,
    stage: str,
    task: Dict[str, Any],
    workspace: TaskWorkspace,
    repo_path: Path,
    log_file: Path,
    trace_writer: Optional[TraceWriter],
    prompt: str,
    resume_session_id: Optional[str] = None,
) -> EngineResult:
    """内置模拟引擎：零 AI 额度演练/测试整条端到端流水线（含续聊）。"""
    zentao_id = task["zentao_id"]
    title = task["title"] or f"禅道 {zentao_id}"
    branch = task.get("branch_name") or f"feature/dev/task-{zentao_id}"
    mock_sid = resume_session_id or f"mock-sid-{stage}-{task['id']}-{uuid.uuid4().hex[:6]}"

    if trace_writer:
        trace_writer.emit(
            "system",
            f"mock 引擎启动 ({stage})" + (f" [续聊 {mock_sid}]" if resume_session_id else ""),
        )

    if stage == "clarify":
        extra_note = (
            "\n- 已按用户补充说明同步刷新需求解读口径。\n"
            if resume_session_id
            else ""
        )
        req_doc = (
            f"# 需求解读：{title}（#{zentao_id}）\n\n"
            "## 1. 几句大白话讲透\n"
            f"- **原来痛点**：当前业务在处理「{title}」场景时缺少统一入口或状态展示，人工核对费时易错。\n"
            f"- **这次改什么**：围绕禅道 #{zentao_id} 的业务诉求，在目标页面/流程中补齐操作动作与信息展示。\n"
            "- **最终效果**：业务人员按标准流程操作后即可直接看到准确结果，且不影响历史存量单据。\n\n"
            "## 2. 业务流程图\n"
            "```mermaid\n"
            "flowchart TD\n"
            f'    A["用户进入目标业务页面 (#{zentao_id})"] --> B["触发本次需求操作 / 查询"]\n'
            '    B --> C{"业务前置条件校验"}\n'
            '    C -- "满足条件" --> D["执行核心业务处理并更新状态"]\n'
            '    C -- "不满足" --> E["页面给出明确业务提示"]\n'
            '    D --> F["页面展示最新结果 / 下游同步生效"]\n'
            "```\n\n"
            "## 3. 核心规则与边界要点\n"
            "- 仅针对满足业务前置条件的单据/记录生效，异常分支需给出清晰提示。\n"
            "- 历史存量数据保持兼容，不破坏既有流转。"
            + ("\n" + extra_note.strip() if extra_note else "")
            + "\n"
        )
        workspace.write_text(workspace.requirement_path, req_doc)
        out = f"[mock] 已生成大白话需求解读与流程图 {workspace.requirement_path}"

    elif stage == "spec_question":
        out = "[mock] 已回答问题，规格不变"
    elif stage == "analyze" and (task.get("extra_context") or {}).get("planning_mode") == "openspec":
        from mt_pipeline.openspec_flow import mock
        out = mock(task["project"])
    elif stage == "analyze":
        from mt_pipeline.multi_repo import get_task_target_projects

        extra_note = ""
        if resume_session_id:
            extra_note = "\n\n> 已基于原会话续聊吸收用户最新回复并更新方案。\n"
        m_targets = re.search(r"MOCK_TARGET_PROJECTS:\s*(.+)", prompt or "")
        if m_targets:
            target_line = m_targets.group(1).strip()
        else:
            t_projs = get_task_target_projects(task)
            target_line = ", ".join(t_projs) if t_projs else str(task.get("project") or "trade_cloud")
        plan = (
            f"# 实施方案：{title}（#{zentao_id}）\n\n"
            "> **大白话摘要**\n"
            f"> - **问题是什么**：处理禅道 #{zentao_id}（{title}）。\n"
            "> - **改哪里**：按最小改动原则修改目标模块对应实现与单测。\n"
            "> - **业务影响**：仅影响本需求涉及入口，无历史数据破坏。\n\n"
            "## 1. 影响面分析\n"
            f"- 仓库：`{repo_path}`\n"
            "- 调用链：已通过只读分析定位目标入口。\n\n"
            "## 2. 最小改动方案\n"
            "1. 复用现有 Service / DTO / 工具类，不新增冗余抽象。\n"
            "2. 补齐对应聚焦单元测试。\n\n"
            "## 3. 自测验证清单\n"
            "1. `BUILD_TEST` 硬门禁运行构建锁下的编译与聚焦单测。\n"
            "| 编号 | 场景 | 操作与预期 |\n|---|---|---|\n| 1.1 | 主流程 | 操作成功 |\n\n"
            "## 4. 待确认项\n"
            "1. 无额外高风险取舍，批准后直接进入编码。\n"
            + extra_note
            + f"\nTARGET_PROJECTS: {target_line}\n"
        )
        workspace.write_text(workspace.plan_path, plan)
        out = f"[mock] 已生成方案 {workspace.plan_path}"

    elif stage == "implement":
        from mt_pipeline.multi_repo import get_task_bound_repos

        bound_repos = get_task_bound_repos(task)
        target_dirs = (
            [Path(b["repo_path"]) for b in bound_repos if b.get("repo_path")]
            if bound_repos
            else [repo_path]
        )
        written_markers: List[str] = []
        content = f"mock change for zentao #{zentao_id}: {title}\n"
        if resume_session_id:
            content += "resumed fix applied\n"
        for d in target_dirs:
            if d.exists():
                mk = d / f".mt-mock-{zentao_id}.txt"
                mk.write_text(content, encoding="utf-8")
                written_markers.append(mk.name)
        marker_label = written_markers[0] if written_markers else f".mt-mock-{zentao_id}.txt"
        delta_line = "NONE"
        m_delta = re.search(r"MOCK_FORCE_DATA_DELTA:\s*(.+)", prompt or "")
        if m_delta:
            delta_line = m_delta.group(1).strip()
        report = (
            f"# 编码实现报告（#{zentao_id}）\n\n"
            f"- 分支：`{branch}`\n"
            f"- 修改文件：`{marker_label}`（共 {len(written_markers)} 仓）\n"
            f"- 会话：`{mock_sid}`\n"
            "IMPL_STATUS: COMPLETE\n"
            f"TEST_DATA_DELTA: {delta_line}\n"
        )
        workspace.write_text(workspace.implement_report_path, report)
        out = f"[mock] 已完成编码并写入 {marker_label}"

    elif stage == "prep_test_data":
        extra_ctx = task.get("extra_context") or {}
        ext_allowed = bool(extra_ctx.get("allow_external_api")) and bool(
            str(extra_ctx.get("external_api_whitelist") or "").strip()
        )
        ext_tag = (
            f"有限授权白名单（{str(extra_ctx.get('external_api_whitelist')).strip()}）"
            if ext_allowed
            else "未授权（严格禁止触发外部三方 API，涉外环节均停在前置状态）"
        )
        if "PREP_TEST_DATA · 阶段 B" in (prompt or "") or resume_session_id:
            prev_md = workspace.valid_selftest_data().strip()
            data_doc = (
                (prev_md + "\n\n" if prev_md else f"# 测试数据准备清单（#{zentao_id}）\n\n")
                + "## [阶段 B 按编码差异更新]\n"
                + f"- 会话：`{mock_sid}`\n"
                + f"- 造数路径：公共测试环境正常业务流程（只读 SQL 核验，0 写库）\n"
                + f"- 外部 API 门禁：{ext_tag}\n"
                + f"- 增量补充单号：`MOCK-DELTA-{zentao_id}-02`\n"
            )
            out = "[mock] 已按编码期差异增量更新 docs/selftest-data.md"
        else:
            data_doc = (
                f"# 测试数据准备清单（#{zentao_id}）\n\n"
                "## 场景数据\n"
                f"- 会话：`{mock_sid}`\n"
                "- 造数路径：公共测试环境正常业务页面/网关流程（数据库严格只读核验，无写库 DML）\n"
                f"- 外部 API 门禁：{ext_tag}\n"
                f"- 场景 1 预造单号：`MOCK-BIZ-{zentao_id}-01`（状态已由只读 SQL 回读确认）\n"
                "## 只读核验\n已确认\n## 待还原数据\n- 待还原基础数据原值：无\n## 本地待办\n无\n"
            )
            out = "[mock] 已完成并行测试数据准备 docs/selftest-data.md"
        workspace.write_text(workspace.selftest_data_path, data_doc)

    elif stage == "selftest":
        from mt_pipeline.selftest_progress import init_progress, set_item

        from mt_pipeline.selftest_progress import load_progress

        progress = load_progress(workspace.selftest_progress_path) or init_progress(
            workspace.selftest_progress_path, [{"id": "1.1", "title": "主流程"}]
        )
        for item in progress["items"]:
            if item["status"] not in ("pass", "skip"):
                set_item(workspace.selftest_progress_path, item["id"], "pass", "traceUUID=MOCK-TRACE-001")
        report = (
            f"# 自测报告（#{zentao_id}）\n\n"
            f"- 环境：本地受管服务（`http://localhost:18051/lms/login.html`）\n"
            f"- 分支：`{branch}`\n"
            "- 场景 1（主流程）：通过（[mock] 证据 traceUUID=MOCK-TRACE-001）\n"
            "- 本地服务状态：保留运行，自测数据保留痕迹。\n"
        )
        workspace.write_text(workspace.selftest_report_path, report)
        out = "[mock] 自测通过并生成自测报告"

    elif stage == "review":
        report = (
            f"# 独立代码审查报告（#{zentao_id}）\n\n"
            "- 审查引擎：`mock`\n"
            "- 结论：`PASS`（未发现阻断性缺陷 P0/P1）\n"
            "- 检查项：事务边界、并发锁、SQL 规范、空指针与最小改动均符合要求。\n"
            '```review-verdict\n{"verdict":"PASS","issues":[]}\n```\n'
        )
        workspace.write_text(workspace.review_report_path, report)
        out = "[mock] 独立审查通过"

    elif stage == "plan_review":
        out = '[mock] 方案复核完成，没有发现问题\n```plan-review-json\n{"findings": []}\n```'

    elif stage == "acceptance":
        out = "验收结论：阻塞\nmock 仅演练流程，未打开真实浏览器，不能判定通过。"

    elif stage == "mr_triage":
        report = (
            f"# MR 评审意见只读核实报告（#{zentao_id}）\n\n"
            "### 1. 核实结论总览\n"
            "- 1. [建议必改] 经核实代码确实存在边界缺陷，建议修复。\n"
            "- 推荐修改：1；建议跳过：无\n\n"
            "### 2. 逐条代码与需求核实依据\n"
            "- 第 1 条：[mock] 已只读核对相关文件，确认需要定点修复。\n"
        )
        workspace.write_text(workspace.mr_triage_path, report)
        out = "[mock] MR 评审意见只读核实完成"

    elif stage == "draft_mr":
        prefix = "fix" if task.get("item_type") == "bug" else "feat"
        title_line = f"{prefix}(#{zentao_id}): {title}"
        commit_msg = f"{title_line}\n\n完成禅道 #{zentao_id} 的最小改动实现与自测。\n"
        mr_desc = (
            "## 业务目标\n\n"
            f"{title}\n\n"
            "## 变更内容\n\n"
            f"- 详见提交记录（禅道 #{zentao_id}）\n\n"
            "## 验证情况\n\n"
            "- 本地编译与自测通过，完整证据见禅道备注。\n"
        )
        zentao_note = (
            "【影响点】\n"
            f"1. {title}\n\n"
            "【实现内容】\n"
            f"1. 按确认方案完成 #{zentao_id} 实现。\n\n"
            "【需人工处理】\n"
            "无\n\n"
            "【测试】\n"
            "环境：本地测试环境\n"
            "代码：{{COMMIT}}（{{BRANCH}}）\n"
            "1. 主路径验证：通过（traceUUID=MOCK-TRACE-001）\n\n"
            "【MR】\n"
            "dev：{{DEV_MR}}\n"
            "master Draft：{{MASTER_MR}}\n"
        )
        workspace.write_mr_draft(
            {
                "commit_message": commit_msg,
                "mr_title": title_line,
                "mr_description": mr_desc,
                "zentao_note": zentao_note,
            }
        )
        out = "[mock] 已生成 MR 描述、commit 信息与禅道备注草稿"
    else:
        out = f"[mock] 阶段 {stage} 完成"

    if trace_writer:
        trace_writer.emit("result", out)

    log_file.parent.mkdir(parents=True, exist_ok=True)
    log_file.write_text(
        f"[{_ts()}] === MOCK ENGINE ({stage}, sid={mock_sid}) ===\n"
        f"[{_ts()}] cwd: {repo_path}\n"
        f"[{_ts()}] {out}\n",
        encoding="utf-8",
    )
    return EngineResult(
        exit_code=0,
        output_text=out,
        command_display=f"mock-engine:{stage}",
        log_path=str(log_file),
        trace_path=str(trace_writer.trace_path) if trace_writer else "",
        session_id=mock_sid,
        cost_usd=0.0,
        duration_ms=50,
    )


def _clean_engine_env(base_env: Optional[Dict[str, str]] = None) -> Dict[str, str]:
    """剥离外层 uv run 注入的 VIRTUAL_ENV 与 .venv/bin，使 AI 子进程恢复宿主机原生系统环境变量。"""
    env = dict(os.environ if base_env is None else base_env)
    venv = env.pop("VIRTUAL_ENV", "").rstrip("/")
    if venv:
        venv_bin = f"{venv}/bin"
        env["PATH"] = os.pathsep.join(
            p for p in env.get("PATH", "").split(os.pathsep) if p.rstrip("/") != venv_bin
        )
    for k in ("ZENTAO_URL", "ZENTAO_ACCOUNT", "ZENTAO_PASSWORD"):
        if k in env:
            env[k] = env[k].rstrip("\r\n")
    return env


_STDERR_ERROR_LINE_RE = re.compile(
    r"(?:^|\b)(?:error|fatal|panic|exception|traceback|invalid\b|unknown\b|"
    r"not recognized|not found|permission denied|unauthorized|forbidden|failed)\b",
    re.IGNORECASE,
)


def summarize_stderr_error(stderr_lines: List[str], max_chars: int = 600) -> str:
    """从引擎 stderr 提取错误摘要：优先保留首部关键错误行与尾部上下文，防止长候选列表截丢真正根因。"""
    cleaned = [str(ln).rstrip() for ln in (stderr_lines or []) if str(ln).strip()]
    if not cleaned:
        return ""
    if len(cleaned) <= 6:
        return "\n".join(cleaned).strip()[:max_chars]

    picked_indices: List[int] = []
    for idx, ln in enumerate(cleaned):
        if _STDERR_ERROR_LINE_RE.search(ln):
            picked_indices.append(idx)
            if len(picked_indices) >= 3:
                break
    if 0 not in picked_indices:
        picked_indices.insert(0, 0)
    first_err_idx = picked_indices[0]
    for extra_idx in range(first_err_idx + 1, min(len(cleaned), first_err_idx + 4)):
        if extra_idx not in picked_indices:
            picked_indices.append(extra_idx)

    tail_start = max(0, len(cleaned) - 3)
    tail_indices = [
        i for i in range(tail_start, len(cleaned)) if i not in picked_indices
    ]

    out_lines: List[str] = [cleaned[i] for i in sorted(picked_indices)]
    if tail_indices:
        gap = min(tail_indices) - max(picked_indices) - 1
        if out_lines and gap > 0:
            out_lines.append(f"... (省略中间 {gap} 行)")
        out_lines.extend(cleaned[i] for i in tail_indices)
    return "\n".join(out_lines).strip()[:max_chars]


def run_engine(
    engine_cfg: StageEngineConfig,
    *,
    stage: str,
    prompt: str,
    cwd: Path,
    log_file: Path,
    task: Dict[str, Any],
    workspace: TaskWorkspace,
    extra_add_dirs: Optional[List[Path]] = None,
    resume_session_id: Optional[str] = None,
    trace_writer: Optional[TraceWriter] = None,
    on_progress: Optional[Callable[[str], None]] = None,
    on_session: Optional[Callable[[str], None]] = None,
    cancel_event: Optional[threading.Event] = None,
    prior_session_cost_usd: float = 0.0,
    timeout_policy: Optional[Callable[[float], Optional[str]]] = None,
) -> EngineResult:
    """流式运行无头 AI 引擎，支持会话续聊、实时轨迹写入、增量成本与权限拦截检测。"""
    if (engine_cfg.engine or "").strip().lower() == "mock":
        return _run_mock_stage(
            stage=stage,
            task=task,
            workspace=workspace,
            repo_path=cwd,
            log_file=log_file,
            trace_writer=trace_writer,
            prompt=prompt,
            resume_session_id=resume_session_id,
        )

    add_dirs = [workspace.dir]
    for d in (extra_add_dirs or []):
        if d and d.exists() and d not in add_dirs:
            add_dirs.append(d)
    agent_root_env = os.environ.get("MT_AGENT_ROOT", "").strip()
    if agent_root_env and stage != "acceptance" and engine_cfg.engine.strip().lower() != "codex":
        agent_root = Path(agent_root_env)
        if agent_root.exists() and agent_root not in add_dirs:
            add_dirs.append(agent_root)

    cmd_info = build_engine_command(
        engine_cfg,
        prompt=prompt,
        cwd=cwd,
        add_dirs=add_dirs,
        resume_session_id=resume_session_id,
        prior_session_cost_usd=prior_session_cost_usd,
    )
    if cmd_info.engine == "codex" and engine_cfg.readonly:
        add_dirs = []
    log_file.parent.mkdir(parents=True, exist_ok=True)

    env = _clean_engine_env()

    max_attempts = (
        len(_AGY_TRANSIENT_RETRY_DELAYS_SEC) + 1 if cmd_info.engine == "agy" else 1
    )
    last_rc = -1
    final_text = ""
    assistant_chunks: List[str] = []
    stderr_lines: List[str] = []
    all_denials: List[str] = []
    captured_session_id = resume_session_id or ""
    captured_cost = 0.0
    tool_calls_count = 0
    fuse_reason = ""
    timeout_reason = ""
    cancelled = False
    codex = CodexStream() if cmd_info.engine == "codex" else None
    stream_error = ""
    overall_start = time.monotonic()

    with log_file.open("w", encoding="utf-8", buffering=1) as lf:
        resume_tag = f", resume={resume_session_id}" if resume_session_id else ""
        header = (
            f"启动引擎: {cmd_info.engine} (model={engine_cfg.model or 'default'}, "
            f"effort={engine_cfg.effort or 'default'}, "
            f"readonly={engine_cfg.readonly}{resume_tag})"
        )
        lf.write(
            f"[{_ts()}] {header}\n"
            f"[{_ts()}] 工作目录: {cwd}\n"
            f"[{_ts()}] 授权目录: {', '.join(str(d) for d in add_dirs)}\n"
            f"[{_ts()}] 命令: {cmd_info.display}\n"
            f"[{_ts()}] ----------------------------------------\n"
        )
        lf.flush()
        if trace_writer:
            trace_writer.emit("system", header, cmd_info.display)
        if on_progress:
            on_progress(f"已启动 {cmd_info.engine}，等待首条输出...")

        for attempt in range(1, max_attempts + 1):
            final_text = ""
            assistant_chunks = []
            stderr_lines = []
            all_denials = []
            saw_eof_err = False
            start_ts = time.monotonic()

            try:
                with engine_stdin(cmd_info.engine, prompt) as stdin:
                    proc = subprocess.Popen(
                        cmd_info.cmd,
                        cwd=str(cwd),
                        stdin=stdin,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE,
                        text=True,
                        bufsize=1,
                        env=env,
                    )
            except FileNotFoundError:
                last_rc = 127
                msg = f"未找到引擎可执行文件: {cmd_info.cmd[0]}"
                lf.write(f"[{_ts()}] [错误] {msg}\n")
                if trace_writer:
                    trace_writer.emit("error", msg)
                return EngineResult(
                    exit_code=127,
                    output_text="",
                    command_display=cmd_info.display,
                    log_path=str(log_file),
                    trace_path=str(trace_writer.trace_path) if trace_writer else "",
                    error_summary=msg,
                )

            lf.write(
                f"[{_ts()}] 进程已启动 PID={proc.pid} (第 {attempt}/{max_attempts} 次)\n"
            )
            lf.flush()

            def _drain_stderr() -> None:
                assert proc.stderr is not None
                for raw_err in proc.stderr:
                    line_err = raw_err.rstrip("\n")
                    if not line_err:
                        continue
                    stderr_lines.append(line_err)
                    lf.write(f"[{_ts()}] [stderr] {line_err[:400]}\n")
                    lf.flush()
                    if trace_writer:
                        trace_writer.emit("stderr", line_err[:220])

            err_thread = threading.Thread(target=_drain_stderr, daemon=True)
            err_thread.start()

            timed_out = False

            def _watchdog() -> None:
                nonlocal timed_out, cancelled, timeout_reason
                while proc.poll() is None:
                    if cancel_event and cancel_event.is_set():
                        cancelled = True
                        lf.write(
                            f"[{_ts()}] [中止] 收到人工中止请求，正在终止 PID={proc.pid}\n"
                        )
                        lf.flush()
                        if trace_writer:
                            trace_writer.emit("error", "收到人工中止请求，正在终止子进程")
                        proc.terminate()
                        time.sleep(2)
                        if proc.poll() is None:
                            proc.kill()
                        return
                    elapsed_now = time.monotonic() - start_ts
                    if timeout_policy is not None:
                        pol_reason = timeout_policy(elapsed_now)
                        if pol_reason:
                            timed_out = True
                            timeout_reason = pol_reason
                            lf.write(
                                f"[{_ts()}] [超时] {pol_reason}，正在终止 PID={proc.pid}\n"
                            )
                            lf.flush()
                            if trace_writer:
                                trace_writer.emit("error", f"{pol_reason}，已强制终止")
                            proc.terminate()
                            time.sleep(2)
                            if proc.poll() is None:
                                proc.kill()
                            return
                    elif elapsed_now > engine_cfg.timeout_sec:
                        timed_out = True
                        lf.write(
                            f"[{_ts()}] [超时] 超过 {engine_cfg.timeout_sec}s，正在终止 PID={proc.pid}\n"
                        )
                        lf.flush()
                        if trace_writer:
                            trace_writer.emit(
                                "error", f"执行超时（>{engine_cfg.timeout_sec}s），已强制终止"
                            )
                        proc.terminate()
                        time.sleep(2)
                        if proc.poll() is None:
                            proc.kill()
                        return
                    time.sleep(0.5)

            wd_thread = threading.Thread(target=_watchdog, daemon=True)
            wd_thread.start()

            last_progress_ts = 0.0
            tool_calls_count = 0
            fuse_reason = ""
            assert proc.stdout is not None
            for raw_line in proc.stdout:
                parsed = parse_stream_line(cmd_info.engine, raw_line, codex)
                if parsed.get("session_id") and parsed["session_id"] != captured_session_id:
                    captured_session_id = parsed["session_id"]
                    if on_session:
                        on_session(captured_session_id)
                if parsed.get("cost_usd"):
                    captured_cost = float(parsed["cost_usd"])
                if parsed.get("trace_kind") == "tool_use":
                    tool_calls_count += 1
                if parsed.get("is_eof_err"):
                    saw_eof_err = True
                if parsed.get("denials"):
                    for dn in parsed["denials"]:
                        if dn not in all_denials:
                            all_denials.append(dn)
                            if trace_writer:
                                trace_writer.emit("denial", f"权限被拒: {dn}")
                if parsed.get("final_text") is not None:
                    final_text = parsed["final_text"]
                if parsed.get("assistant_text"):
                    assistant_chunks.append(parsed["assistant_text"])
                if parsed.get("log_line"):
                    lf.write(f"[{_ts()}] {parsed['log_line']}\n")
                    lf.flush()
                    if trace_writer:
                        trace_writer.emit(
                            parsed.get("trace_kind", "system"),
                            parsed["log_line"],
                        )
                if parsed.get("progress") and on_progress:
                    now_m = time.monotonic()
                    if (
                        now_m - last_progress_ts >= 1.2
                        or parsed.get("final_text") is not None
                    ):
                        on_progress(parsed["progress"])
                        last_progress_ts = now_m

                # 工具调用轮次 / 单阶段本轮增量费用实时硬熔断（覆盖所有引擎）
                # 注意：Claude --resume 返回的 cost_usd 是会话累计值，先扣减历史水位得到本轮增量；
                # 且如果本行已经产出完整 final_text（正常收尾），不再反手杀掉并丢弃已完成的结果。
                turn_cost_so_far = (
                    max(0.0, captured_cost - prior_session_cost_usd)
                    if (
                        resume_session_id
                        and prior_session_cost_usd > 0
                        and captured_cost >= prior_session_cost_usd
                    )
                    else captured_cost
                )
                is_final_turn_line = parsed.get("final_text") is not None
                if (
                    not fuse_reason
                    and not is_final_turn_line
                    and engine_cfg.max_tool_calls
                    and engine_cfg.max_tool_calls > 0
                    and tool_calls_count > engine_cfg.max_tool_calls
                ):
                    fuse_reason = (
                        f"触发工具调用轮次熔断（已调用 {tool_calls_count} 次 > 上限 {engine_cfg.max_tool_calls} 次），已终止以防死循环"
                    )
                elif (
                    not fuse_reason
                    and not is_final_turn_line
                    and engine_cfg.max_budget_usd
                    and engine_cfg.max_budget_usd > 0
                    and turn_cost_so_far > engine_cfg.max_budget_usd
                ):
                    fuse_reason = (
                        f"触发单阶段费用熔断（本轮已花费 ${turn_cost_so_far:.3f} > 上限 ${engine_cfg.max_budget_usd:.2f}），已自动中止"
                    )
                elif (
                    is_final_turn_line
                    and engine_cfg.max_budget_usd
                    and engine_cfg.max_budget_usd > 0
                    and turn_cost_so_far > engine_cfg.max_budget_usd
                ):
                    warn_msg = (
                        f"本轮已正常输出最终结果，增量费用 ${turn_cost_so_far:.3f} 略超单轮上限 ${engine_cfg.max_budget_usd:.2f}（已保留成果未丢弃）"
                    )
                    lf.write(f"[{_ts()}] [提示] {warn_msg}\n")
                    lf.flush()
                    if trace_writer:
                        trace_writer.emit("system", warn_msg)
                if fuse_reason:
                    lf.write(f"[{_ts()}] [熔断] {fuse_reason}\n")
                    lf.flush()
                    if trace_writer:
                        trace_writer.emit("error", fuse_reason)
                    proc.terminate()
                    try:
                        proc.wait(timeout=3)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                    break

            proc.wait()
            err_thread.join(timeout=3)
            wd_thread.join(timeout=3)

            last_rc = (
                125
                if fuse_reason
                else (124 if timed_out else (130 if cancelled else proc.returncode))
            )
            if codex and not (cancelled or timed_out or fuse_reason):
                stream_error = codex.failure(last_rc)
                if stream_error:
                    last_rc = last_rc or 1
                    final_text = ""
                    lf.write(f"[{_ts()}] [错误] {stream_error}\n")
                    if trace_writer:
                        trace_writer.emit("error", stream_error)
            if all_denials:
                lf.write(
                    f"[{_ts()}] [权限拦截] 共 {len(all_denials)} 项被拒:\n"
                    + "\n".join(f"  - {d}" for d in all_denials)
                    + "\n"
                )
            lf.write(f"[{_ts()}] 进程退出 EXIT={last_rc}\n")
            lf.flush()

            if cancelled or timed_out or fuse_reason:
                break

            combined_err = "\n".join(stderr_lines)
            combined_low = f"{combined_err}\n{final_text}".lower()
            is_transient_agy_eof = saw_eof_err or _is_agy_transient_err_text(combined_low)
            has_started_work = bool(
                tool_calls_count > 0 or final_text.strip() or assistant_chunks
            )
            if (
                cmd_info.engine == "agy"
                and last_rc != 0
                and is_transient_agy_eof
                and not has_started_work
                and attempt < max_attempts
            ):
                wait_sec = _AGY_TRANSIENT_RETRY_DELAYS_SEC[
                    min(attempt - 1, len(_AGY_TRANSIENT_RETRY_DELAYS_SEC) - 1)
                ]
                lf.write(
                    f"[{_ts()}] 检测到 agy 偶发网络/EOF 异常，{wait_sec} 秒后第 {attempt + 1}/{max_attempts} 次重试...\n"
                )
                lf.flush()
                if trace_writer:
                    trace_writer.emit(
                        "system",
                        f"agy 偶发网络/EOF，{wait_sec} 秒后第 {attempt + 1}/{max_attempts} 次重试",
                    )
                if on_progress:
                    on_progress(
                        f"agy 偶发网络/EOF，{wait_sec} 秒后进行第 {attempt + 1}/{max_attempts} 次重试..."
                    )
                if cancel_event:
                    if cancel_event.wait(wait_sec):
                        cancelled = True
                        last_rc = 130
                        lf.write(f"[{_ts()}] [中止] 等待重试期间收到人工中止请求\n")
                        lf.flush()
                        if trace_writer:
                            trace_writer.emit("error", "等待重试期间收到人工中止请求")
                        break
                else:
                    time.sleep(wait_sec)
                continue
            break

    output_text = final_text.strip()
    if not output_text and assistant_chunks:
        output_text = (
            assistant_chunks[-1]
            if cmd_info.engine in ("claude", "agy")
            else "\n".join(assistant_chunks)
        )
    # 兜底：Claude 在 plan 模式下若末尾因 ExitPlanMode 不可用仅回了一段短说明，自动取前序实质内容块
    if (
        cmd_info.engine == "claude"
        and assistant_chunks
        and len(output_text) < 400
        and re.search(r"ExitPlanMode|上一条消息|最终输出", output_text, re.IGNORECASE)
    ):
        for chunk in reversed(assistant_chunks):
            c_str = chunk.strip()
            if c_str and c_str != output_text and len(c_str) > len(output_text):
                output_text = c_str
                break

    quota_err = detect_quota_or_rate_limit_error(output_text) if last_rc == 0 else ""
    if quota_err:
        last_rc = 1

    err_summary = ""
    if fuse_reason:
        err_summary = fuse_reason
    elif cancelled:
        err_summary = "已被人工中止"
    elif quota_err:
        err_summary = (
            f"AI 引擎触发额度/限流限制（已保护现有产物不被覆盖，建议切换其他引擎后重跑）：{quota_err}"
        )
    elif last_rc == 124:
        err_summary = timeout_reason or f"引擎执行超时（>{engine_cfg.timeout_sec}s）"
    elif last_rc != 0:
        err_summary = (
            stream_error or summarize_stderr_error(stderr_lines) or output_text or f"exit={last_rc}"
        ).strip()[:600]

    turn_cost = (
        max(0.0, captured_cost - prior_session_cost_usd)
        if (
            resume_session_id
            and prior_session_cost_usd > 0
            and captured_cost >= prior_session_cost_usd
        )
        else captured_cost
    )
    duration_ms = int((time.monotonic() - overall_start) * 1000)
    return EngineResult(
        exit_code=last_rc,
        output_text=output_text,
        command_display=cmd_info.display,
        log_path=str(log_file),
        trace_path=str(trace_writer.trace_path) if trace_writer else "",
        session_id=captured_session_id,
        cost_usd=turn_cost,
        raw_session_cost_usd=captured_cost,
        duration_ms=duration_ms,
        error_summary=err_summary,
        cancelled=cancelled,
        permission_denials=all_denials,
        tool_calls=tool_calls_count,
        budget_exceeded=bool(fuse_reason),
        fuse_reason=fuse_reason,
        assistant_chunks=list(assistant_chunks),
        partial_text="\n\n".join(codex.messages) if codex and last_rc in (124, 125) else "",
    )
