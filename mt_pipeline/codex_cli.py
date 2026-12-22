"""Codex exec 的 JSONL 协议。只保留轨迹摘要，工具参数、输出和推理内容不写入日志。"""

from __future__ import annotations

import json
from typing import Any

_TOOLS = {
    "command_execution": "执行命令",
    "file_change": "修改文件",
    "mcp_tool_call": "MCP 工具",
    "web_search": "网页搜索",
    "collab_tool_call": "协作工具",
    "dynamic_tool_call": "动态工具",
}


def _event(kind: str, message: str, **fields: Any) -> dict[str, Any]:
    return {"trace_kind": kind, "log_line": message, "progress": message, **fields}


class CodexStream:
    """一次 exec 对应一个 turn。中途消息、失败或截断的输出不能作为阶段产物。"""

    def __init__(self) -> None:
        self._last_message = ""
        self._tools: set[str] = set()
        self.completed = False
        self.error = ""
        self.warning = ""

    def feed(self, line: str) -> dict[str, Any]:
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            return {}
        if not isinstance(event, dict):
            return {}
        kind = event.get("type")
        if kind == "thread.started":
            return _event("system", "Codex 会话已就绪", session_id=event.get("thread_id"))
        if kind == "turn.started":
            return _event("system", "Codex 开始处理")
        if kind in ("error", "turn.failed"):
            err = event.get("error") or event
            if isinstance(err, dict):
                err = err.get("message")
            message = str(err or self.warning or "Codex 执行失败")[:500]
            if kind == "turn.failed":
                self.error = message
            else:
                # CLI 断线重连时也会产生 error，最终以 turn 的状态为准。
                self.warning = message
            return _event("error", message)
        if kind == "turn.completed":
            self.completed = True
            usage = event.get("usage") or {}
            note = "Codex 完成"
            if isinstance(usage, dict) and "input_tokens" in usage:
                note += (f" · 输入 {usage['input_tokens']}（缓存 {usage.get('cached_input_tokens', 0)}）"
                         f" · 输出 {usage.get('output_tokens', 0)} tokens")
            return _event("result", note, final_text=self._last_message)
        item = event.get("item")
        if not isinstance(item, dict) or kind not in ("item.started", "item.completed"):
            return {}
        typ = item.get("type")
        if typ == "agent_message" and kind == "item.completed":
            text = str(item.get("text") or "").strip()
            if text and item.get("phase") != "commentary":
                self._last_message = text
            return _event("ai_text", f"Codex 输出 {len(text)} 字符")
        if typ not in _TOOLS:
            return {}
        label = _TOOLS[typ]
        if typ == "mcp_tool_call":
            label += f" {item.get('server', '')}.{item.get('tool', '')}"[:100]
        elif typ == "file_change":
            label += f"（{len(item.get('changes') or [])} 个文件）"
        # 文件变更等可能只发 completed，按 item.id 去重。
        key = item.get("id")
        first = key not in self._tools
        if key:
            self._tools.add(key)
        if kind == "item.started" and not first:
            return {}
        fields = {}
        if kind == "item.completed":
            status = item.get("status") or "completed"
            label += f" · {status}"
            if item.get("exit_code") is not None:
                label += f"（exit={item['exit_code']}）"
            if status in ("denied", "declined", "rejected"):
                fields["denials"] = [label]
        return _event("tool_use" if first else "tool_result", label, **fields)

    def failure(self, exit_code: int) -> str:
        if self.error:
            return self.error
        if not self.completed or exit_code:
            return self.warning or ("" if exit_code else "Codex 输出中断，未收到 turn.completed")
        if not self._last_message:
            return "Codex 未返回最终回复"
        return ""
