"""自测阶段「按打卡续期」的超时策略。

固定总时长超时会在 AI 正常推进时误杀大任务；自测有进度文件打卡信号，改为：
- 连续 `idle_kill_min` 分钟没有新打卡（或报告落盘）→ 判定卡住，返回终止原因；
- 不设总时长硬上限，每跑满 `long_run_alert_min` 分钟回调一次长跑告警（只提醒不终止）。
"""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any, Callable, Dict, Optional

from mt_pipeline.selftest_progress import load_progress, summarize


class SelftestTimeoutPolicy:
    """供引擎看门狗周期调用：`policy(elapsed_sec)` 返回非空字符串即终止并作为失败原因。"""

    def __init__(
        self,
        progress_path: Path | str,
        *,
        idle_kill_min: float,
        long_run_alert_min: float = 0,
        report_path: Optional[Path | str] = None,
        on_long_run: Optional[Callable[[int, Dict[str, Any]], None]] = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.path = Path(progress_path)
        self.report_path = Path(report_path) if report_path else None
        self.idle_kill_sec = max(0.0, float(idle_kill_min) * 60.0)
        self.long_run_sec = max(0.0, float(long_run_alert_min) * 60.0)
        self.on_long_run = on_long_run
        self.clock = clock
        self._start_ts = clock()
        self._alerted_rounds = 0
        self._cached_mtime: Optional[float] = None
        self._cached_summary: Dict[str, Any] = summarize(None)

    def _get_progress_state(self) -> tuple[Optional[float], Dict[str, Any]]:
        mtime = self.path.stat().st_mtime if self.path.exists() else None
        if mtime != self._cached_mtime:
            self._cached_mtime = mtime
            data = load_progress(self.path) if mtime is not None else None
            self._cached_summary = summarize(data)
        return mtime, self._cached_summary

    def __call__(self, elapsed_sec: float) -> Optional[str]:
        now = self.clock()
        mtime, summary = self._get_progress_state()

        if self.long_run_sec and self.on_long_run:
            rounds = int((now - self._start_ts) // self.long_run_sec)
            if rounds > self._alerted_rounds:
                self._alerted_rounds = rounds
                try:
                    self.on_long_run(int(rounds * self.long_run_sec // 60), summary)
                except Exception:
                    pass  # 告警失败不影响自测

        if not self.idle_kill_sec:
            return None

        # 沿用上轮进度时文件 mtime 可能早于本轮开始，空闲从本轮开始起算；写最终报告也算有进展
        last_ts = self._start_ts
        if mtime is not None and mtime > last_ts:
            last_ts = mtime
        if self.report_path and self.report_path.exists():
            rep_mtime = self.report_path.stat().st_mtime
            if rep_mtime > last_ts:
                last_ts = rep_mtime

        idle = now - last_ts
        if idle >= self.idle_kill_sec:
            if mtime is None or mtime < self._start_ts:
                where = "本轮启动后一直未打卡"
            else:
                where = f"进度 {summary.get('done', 0)}/{summary.get('total', 0)}"
            return f"自测连续 {int(idle // 60)} 分钟无新打卡进展，判定卡住已终止（{where}）"
        return None
