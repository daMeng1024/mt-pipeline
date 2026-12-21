"""结构化轨迹持久化（events.jsonl）与内存 SSE 实时广播中心。"""

from __future__ import annotations

import json
import queue
import threading
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional


def _ts() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def prompt_file_path(log_path: Path | str) -> Path:
    """每轮 AI 执行的完整提示词文件：与原始日志同名，后缀 .prompt.md。"""
    p = Path(log_path)
    return p.with_name(p.stem + ".prompt.md")


class TaskEventBus:
    """线程安全的任务级事件广播器，供同步后台线程向异步 SSE 客户端推流。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._subscribers: Dict[int, List[queue.Queue]] = {}

    def subscribe(self, task_id: int) -> queue.Queue:
        q: queue.Queue = queue.Queue(maxsize=256)
        with self._lock:
            self._subscribers.setdefault(task_id, []).append(q)
        return q

    def unsubscribe(self, task_id: int, q: queue.Queue) -> None:
        with self._lock:
            lst = self._subscribers.get(task_id)
            if lst and q in lst:
                lst.remove(q)
                if not lst:
                    self._subscribers.pop(task_id, None)

    def publish(self, task_id: int, event_name: str, payload: Dict[str, Any]) -> None:
        item = {"event": event_name, "data": payload}
        with self._lock:
            subs = list(self._subscribers.get(task_id) or [])
        for q in subs:
            try:
                q.put_nowait(item)
            except queue.Full:
                try:
                    q.get_nowait()
                    q.put_nowait(item)
                except Exception:
                    pass


class TraceWriter:
    """把单次阶段运行的每条轨迹写入 events.jsonl，并同步推送给 SSE 订阅者。"""

    def __init__(
        self,
        *,
        task_id: int,
        run_id: int,
        stage: str,
        trace_path: Path,
        bus: Optional[TaskEventBus] = None,
    ) -> None:
        self.task_id = task_id
        self.run_id = run_id
        self.stage = stage
        self.trace_path = trace_path
        self.bus = bus
        self.trace_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._seq = 0

    def emit(self, kind: str, title: str, detail: str = "") -> Dict[str, Any]:
        with self._lock:
            self._seq += 1
            entry = {
                "seq": self._seq,
                "ts": _ts(),
                "run_id": self.run_id,
                "stage": self.stage,
                "kind": kind,
                "title": title[:260],
                "detail": detail[:1200] if detail else "",
            }
            with self.trace_path.open("a", encoding="utf-8") as f:
                f.write(json.dumps(entry, ensure_ascii=False) + "\n")
        if self.bus is not None:
            self.bus.publish(self.task_id, "trace", entry)
        return entry


def read_trace_entries(trace_path: str | Path, limit: int = 200) -> List[Dict[str, Any]]:
    p = Path(trace_path)
    if not p.exists():
        return []
    lines = p.read_text(encoding="utf-8", errors="replace").splitlines()
    entries: List[Dict[str, Any]] = []
    for ln in lines[-limit:]:
        try:
            obj = json.loads(ln)
            if isinstance(obj, dict):
                entries.append(obj)
        except json.JSONDecodeError:
            continue
    return entries
