"""提示词里的长度与用量约束：长文档截断时保住验收清单，并把本轮上限告诉 AI。"""

from __future__ import annotations

import math
import re
from pathlib import Path
from typing import Any, Union

# 用到上限的这个比例就该收尾，留出写结论的余量
_WRAP_UP_RATIO = 0.8
_CASES_HEADING_RE = re.compile(r"^(#{1,6})[^\n]*自测验证清单[^\n]*$", re.M)


def clip_doc(text: str, limit: int, path: Union[Path, str]) -> str:
    """超长时只留开头，并写明被截断和完整文件位置，避免 AI 把半份文档当成全文。"""
    if len(text) <= limit:
        return text
    return f"{text[:limit]}\n\n> 以上只是前 {limit} 字，已截断。完整内容见 `{path}`，先读完再动手。"


def clip_plan(text: str, limit: int, path: Union[Path, str]) -> str:
    """方案超长时优先保住「自测验证清单」。清单通常在后半段，直接按长度截会整段丢掉。"""
    if len(text) <= limit:
        return text
    heading = _CASES_HEADING_RE.search(text)
    if not heading:
        return clip_doc(text, limit, path)
    level = len(heading[1])
    following = re.compile(rf"^#{{1,{level}}}\s", re.M).search(text, heading.end())
    end = following.start() if following else len(text)
    if end <= limit:
        return clip_doc(text, limit, path)
    cases = text[heading.start():end].strip()[:limit]
    head = text[: min(heading.start(), limit - len(cases))].rstrip()
    return (
        f"> 方案共 {len(text)} 字，下面只保留开头和自测验证清单，其余已省略。"
        f"完整内容见 `{path}`，先读完再动手。\n\n"
        + (f"{head}\n\n…（中间省略）…\n\n" if head else "")
        + cases
    )


def usage_hint(eng_cfg: Any) -> str:
    """把本轮的硬上限写进提示词。超限会被强制终止，AI 不知道上限就会一直查到结果作废。"""
    calls = int(getattr(eng_cfg, "max_tool_calls", 0) or 0)
    budget = float(getattr(eng_cfg, "max_budget_usd", 0) or 0)
    if getattr(eng_cfg, "engine", "") == "mock" or not (calls > 0 or budget > 0):
        return ""
    limits = []
    if calls > 0:
        limits.append(f"最多调用 {calls} 次工具")
    # 只有 claude 会回报费用，其他引擎的费用上限不起作用
    if budget > 0 and getattr(eng_cfg, "engine", "") == "claude":
        limits.append(f"费用不超过 {budget:g} 美元")
    if not limits:
        return ""
    wrap_up = f"用到约 {math.floor(calls * _WRAP_UP_RATIO)} 次时" if calls > 0 else "接近上限时"
    return (
        "\n\n## 本轮用量上限\n"
        f"{'，'.join(limits)}。超过会被强制终止，没有输出的结论全部作废。\n"
        "先做最关键的部分。查代码先用符号或关键词定位，同一文件一次读够需要的范围，不要反复小段读取。\n"
        f"{wrap_up}停止展开新的内容，按输出要求交付已有结论，没做完的写明还差什么。\n"
    )
