"""自测进度打卡：Agent 用 CLI 写 docs/selftest-progress.json，后端监控线程读取并告警。

仅依赖 Python 标准库，可被 Agent 直接以脚本方式调用：

    python3 selftest_progress.py --file <进度文件> init <<'EOF'
    1.1|配货包装默认数与上限拦截|默认数 = 入库 − 已包
    1.2|配货包装默认数与上限拦截|包装超入库数被前后端拦截
    EOF
    python3 selftest_progress.py --file <进度文件> set 1.1 doing "扫 RKD 单核对默认数"
    python3 selftest_progress.py --file <进度文件> set 1.1 pass "默认数 3 正确" --evidence selftest-01-main.jpg
    python3 selftest_progress.py --file <进度文件> show
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

STATUSES = ("todo", "doing", "pass", "fail", "skip", "investigating", "blocked")
FINISHED_STATUSES = {"pass", "fail", "skip"}
ALERT_STATUSES = {"fail", "investigating"}
STATUS_LABELS = {
    "todo": "待测",
    "doing": "进行中",
    "pass": "通过",
    "fail": "失败",
    "skip": "跳过",
    "investigating": "排查中",
    "blocked": "受阻",
}
TS_FMT = "%Y-%m-%d %H:%M:%S"


def _now_str() -> str:
    return datetime.now().strftime(TS_FMT)


def load_progress(path: Path | str) -> Optional[Dict[str, Any]]:
    """读取进度文件；不存在或损坏时返回 None。"""
    p = Path(path)
    if not p.exists():
        return None
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
    except Exception:
        return None
    if not isinstance(data, dict) or not isinstance(data.get("items"), list):
        return None
    if any(not isinstance(it, dict) or not isinstance(it.get("id"), str) or not it["id"] for it in data["items"]):
        return None
    return data


def save_progress(path: Path | str, data: Dict[str, Any]) -> None:
    """先写临时文件再原子替换，避免看板读到半截内容。"""
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".selftest-progress-", suffix=".tmp", dir=str(p.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        os.replace(tmp, p)
    except Exception:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def parse_item_line(line: str) -> Optional[Dict[str, str]]:
    """解析 `编号|场景|检查点` 行；空行与 # 注释返回 None。"""
    s = line.strip()
    if not s or s.startswith("#"):
        return None
    parts = [x.strip() for x in s.split("|")]
    if len(parts) >= 3:
        item_id, scenario, title = parts[0], parts[1], "|".join(parts[2:]).strip()
    elif len(parts) == 2:
        item_id, scenario, title = parts[0], "", parts[1]
    else:
        raise ValueError(f"检查点格式应为 `编号|场景|检查点`：{s}")
    if not item_id:
        raise ValueError(f"检查点编号不能为空：{s}")
    return {"id": item_id, "scenario": scenario, "title": title}


def init_progress(
    path: Path | str, items: List[Dict[str, str]], *, force: bool = False
) -> Dict[str, Any]:
    """重置进度文件为全新检查点列表（全部 todo）。

    若当前处于续测保护态（`resuming=True`）且未传 `force=True`，保留已 `pass`/`skip`
    的检查点结论与证据，避免 AI 在续聊重跑时误调 `init` 把已有进度清空。
    """
    if not items:
        raise ValueError("至少需要一个检查点")
    seen = set()
    now = _now_str()
    existing = None if force else load_progress(path)
    preserved_by_id: Dict[str, Dict[str, Any]] = {}
    if existing and existing.get("resuming"):
        for old in existing.get("items") or []:
            oid = str(old.get("id") or "")
            if oid and old.get("status") in ("pass", "skip"):
                preserved_by_id[oid] = dict(old)

    out_items = []
    for it in items:
        if it["id"] in seen:
            raise ValueError(f"检查点编号重复：{it['id']}")
        seen.add(it["id"])
        if it["id"] in preserved_by_id:
            # 已通过的证据只能属于原来的检查点。
            out_items.append(preserved_by_id.pop(it["id"]))
        else:
            out_items.append(
                {
                    "id": it["id"],
                    "scenario": it.get("scenario", ""),
                    "title": it.get("title", ""),
                    "status": "todo",
                    "note": "",
                    "evidence": [],
                    "started_at": "",
                    "updated_at": "",
                }
            )
    # 若旧进度里还有本次 init 未列出的已通过项，也一并保留在末尾防丢
    for leftover in preserved_by_id.values():
        out_items.append(leftover)

    data: Dict[str, Any] = {
        "version": 1,
        "started_at": (existing.get("started_at") or now) if (existing and existing.get("resuming")) else now,
        "updated_at": now,
        "current": "",
        "items": out_items,
    }
    if existing and existing.get("resuming"):
        data["resuming"] = True
    save_progress(path, data)
    return data


def _keep_on_resume(item: Dict[str, Any]) -> bool:
    if item.get("id") == "0.ddl":
        return False
    if item.get("status") == "pass":
        return True
    if item.get("status") != "skip":
        return False
    # 仅保留明确不适用或超出授权范围的场景。预算、环境、数据不足均应重新验证。
    reason = str(item.get("note") or "")
    return any(tag in reason for tag in ("不适用", "超出范围", "未授权", "三方边界", "白名单外", "明确排除"))


def prepare_resume_progress(
    path: Path | str, *, implementation: Optional[Path] = None,
    required: Optional[List[Dict[str, str]]] = None,
    reopen: Optional[List[str]] = None,
) -> Optional[Dict[str, Any]]:
    """保留已通过和明确排除项，把可重试的跳过项、未完成项和失败项恢复为待测。

    reopen 是人工要求补测的关键场景，即使上次因未授权跳过也恢复为待测。

    若文件不存在或没有任何已结束的检查点，返回 None（按全新自测处理）。
    """
    data = load_progress(path)
    if not data or not data.get("items"):
        return None
    # 只核对了环境就被阻断时还没有业务清单，下一轮需重新规划。
    if not any(not str(it["id"]).startswith("0.") for it in data["items"]):
        return None
    if implementation and implementation.exists():
        try:
            started = datetime.strptime(data["started_at"], TS_FMT).timestamp()
        except (TypeError, KeyError, ValueError):
            return None
        if implementation.stat().st_mtime >= started + 1:
            return None
    if not any(it.get("status") in ("pass", "skip", "fail", "blocked") for it in data["items"]):
        return None
    now = _now_str()
    # 补回漏项，换题后的通过记录不能沿用。其他已经核实的场景仍可保留。
    by_id = {it["id"]: it for it in data["items"]}
    if len(by_id) != len(data["items"]):
        return None
    for case in required or []:
        item = by_id.get(case["id"])
        if item is None:
            item = {"id": case["id"]}
            data["items"].append(item)
        if any(item.get(k) != case[k] for k in ("scenario", "title")):
            item.update(scenario=case["scenario"], title=case["title"], status="todo", note="")
    for it in data["items"]:
        if it["id"] in (reopen or []) or not _keep_on_resume(it):
            it["status"] = "todo"
            it["evidence"] = []
            it["started_at"] = ""
            it["updated_at"] = now
    data["resuming"] = True
    data["current"] = ""
    data["updated_at"] = now
    save_progress(path, data)
    return data


def set_item(
    path: Path | str,
    item_id: str,
    status: str,
    note: str = "",
    *,
    evidence: Optional[List[str]] = None,
    scenario: str = "",
    title: str = "",
) -> Dict[str, Any]:
    """更新（或追加）一个检查点的状态。"""
    if status not in STATUSES:
        raise ValueError(f"非法状态 {status}，可选：{', '.join(STATUSES)}")
    data = load_progress(path)
    now = _now_str()
    if data is None:
        data = {"version": 1, "started_at": now, "updated_at": now, "current": "", "items": []}
    item = next((x for x in data["items"] if x.get("id") == item_id), None)
    if item is None:
        item = {
            "id": item_id,
            "scenario": scenario,
            "title": title,
            "status": "todo",
            "note": "",
            "evidence": [],
            "started_at": "",
            "updated_at": "",
        }
        data["items"].append(item)
    if scenario:
        item["scenario"] = scenario
    if title:
        item["title"] = title
    item["status"] = status
    if note:
        item["note"] = note
    if status in ("doing", "investigating") and not item.get("started_at"):
        item["started_at"] = now
    for ev in evidence or []:
        if ev and ev not in item["evidence"]:
            item["evidence"].append(ev)
    item["updated_at"] = now
    data["updated_at"] = now
    data["current"] = item_id
    save_progress(path, data)
    return data


def summarize(data: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """统计进度：总数、已完成、各状态计数、当前检查点。"""
    items = (data or {}).get("items") or []
    counts = {s: 0 for s in STATUSES}
    for it in items:
        st = it.get("status") if it.get("status") in STATUSES else "todo"
        counts[st] += 1
    done = sum(counts[s] for s in FINISHED_STATUSES)
    cur_id = (data or {}).get("current") or ""
    current = next((x for x in items if x.get("id") == cur_id), None)
    return {
        "total": len(items),
        "done": done,
        "counts": counts,
        "current": current,
        "all_finished": bool(items) and done == len(items),
        "updated_at": (data or {}).get("updated_at") or "",
    }


def summary_line(data: Optional[Dict[str, Any]]) -> str:
    s = summarize(data)
    if not s["total"]:
        return "自测进度：尚未打卡"
    line = f"自测 {s['done']}/{s['total']}"
    if s["counts"]["fail"]:
        line += f" · 失败 {s['counts']['fail']}"
    cur = s["current"]
    if cur:
        label = STATUS_LABELS.get(cur.get("status", ""), cur.get("status", ""))
        line += f" · 当前 {cur.get('id')} {label}：{cur.get('title') or ''}"
        if cur.get("note"):
            line += f"（{cur['note']}）"
    return line[:240]


class SelftestProgressWatcher:
    """轮询进度文件：变化时回调摘要；检查点转入失败/排查、或超时未打卡时回调告警。

    告警回调签名：on_alert(kind, payload)，kind ∈ {"item", "stall"}。
    """

    def __init__(
        self,
        path: Path | str,
        *,
        stall_alert_min: float,
        on_change: Optional[Callable[[str, Dict[str, Any]], None]] = None,
        on_alert: Optional[Callable[[str, Dict[str, Any]], None]] = None,
        poll_sec: float = 15.0,
        clock: Callable[[], float] = time.time,
        seed_existing: bool = False,
    ) -> None:
        self.path = Path(path)
        self.stall_sec = max(0.0, float(stall_alert_min) * 60.0)
        self.on_change = on_change
        self.on_alert = on_alert
        self.poll_sec = poll_sec
        self.clock = clock
        self._start_ts = clock()
        self._last_mtime: Optional[float] = None
        self._last_status: Dict[str, str] = {}
        if seed_existing:
            existing = load_progress(self.path)
            for it in (existing or {}).get("items") or []:
                iid = str(it.get("id") or "")
                if iid:
                    self._last_status[iid] = str(it.get("status") or "")
        self._stall_alerted = False
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        self._thread = threading.Thread(target=self._loop, name="selftest-progress-watcher", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=5)

    def _loop(self) -> None:
        while not self._stop.wait(self.poll_sec):
            try:
                self.check_once()
            except Exception:
                pass

    def check_once(self) -> None:
        mtime = self.path.stat().st_mtime if self.path.exists() else None
        data = load_progress(self.path) if mtime is not None else None

        if mtime is not None and mtime != self._last_mtime:
            self._last_mtime = mtime
            self._stall_alerted = False
            if self.on_change:
                self.on_change(summary_line(data), summarize(data))
            for it in (data or {}).get("items") or []:
                iid = str(it.get("id") or "")
                st = str(it.get("status") or "")
                prev = self._last_status.get(iid)
                if st in ALERT_STATUSES and st != prev and self.on_alert:
                    self.on_alert("item", {"item": it, "summary": summarize(data)})
                self._last_status[iid] = st

        if not self.stall_sec or self._stall_alerted:
            return
        s = summarize(data)
        if s["all_finished"]:
            return  # 检查点都结束了，正在写报告，不算卡住
        last_ts = mtime if mtime is not None else self._start_ts
        idle = self.clock() - last_ts
        if idle >= self.stall_sec:
            self._stall_alerted = True
            if self.on_alert:
                self.on_alert(
                    "stall",
                    {"idle_min": int(idle // 60), "summary": s, "never_started": mtime is None},
                )


def _cli(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description="mt-pipeline 自测进度打卡")
    ap.add_argument("--file", required=True, help="进度文件路径（docs/selftest-progress.json）")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p_init = sub.add_parser("init", help="重置检查点；--item 或 stdin 每行 `编号|场景|检查点`")
    p_init.add_argument("--item", action="append", default=[])
    p_init.add_argument("--force", action="store_true", help="强制清空已有续测进度")

    p_set = sub.add_parser("set", help="更新检查点状态")
    p_set.add_argument("item_id")
    p_set.add_argument("status", choices=STATUSES)
    p_set.add_argument("note", nargs="?", default="")
    p_set.add_argument("--evidence", action="append", default=[])
    p_set.add_argument("--scenario", default="")
    p_set.add_argument("--title", default="")

    sub.add_parser("show", help="打印当前进度摘要")

    args = ap.parse_args(argv)
    try:
        if args.cmd == "init":
            lines = list(args.item)
            if not lines and not sys.stdin.isatty():
                lines = sys.stdin.read().splitlines()
            items = [x for x in (parse_item_line(ln) for ln in lines) if x]
            data = init_progress(args.file, items, force=args.force)
        elif args.cmd == "set":
            data = set_item(
                args.file,
                args.item_id,
                args.status,
                args.note,
                evidence=args.evidence,
                scenario=args.scenario,
                title=args.title,
            )
        else:
            data = load_progress(args.file)
    except ValueError as e:
        print(f"错误：{e}", file=sys.stderr)
        return 2
    print(summary_line(data))
    return 0


if __name__ == "__main__":
    raise SystemExit(_cli())
