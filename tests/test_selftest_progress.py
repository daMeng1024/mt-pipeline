"""自测进度打卡：CLI 读写、统计、监控告警判定。"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

from mt_pipeline.selftest_progress import (
    SelftestProgressWatcher,
    init_progress,
    load_progress,
    parse_item_line,
    set_item,
    summarize,
    summary_line,
)

CLI = Path(__file__).resolve().parents[1] / "mt_pipeline" / "selftest_progress.py"


def _items():
    return [
        {"id": "1.1", "scenario": "配货包装", "title": "默认数正确"},
        {"id": "1.2", "scenario": "配货包装", "title": "超入库被拦截"},
        {"id": "2.1", "scenario": "改数量少货", "title": "生成盘点亏损出库单"},
    ]


def test_parse_item_line():
    assert parse_item_line("  ") is None
    assert parse_item_line("# 注释") is None
    assert parse_item_line("1.1|场景|标题|含竖线") == {
        "id": "1.1",
        "scenario": "场景",
        "title": "标题|含竖线",
    }
    assert parse_item_line("2.1|只有标题") == {"id": "2.1", "scenario": "", "title": "只有标题"}
    with pytest.raises(ValueError):
        parse_item_line("没有分隔")


def test_init_set_summarize(tmp_path):
    f = tmp_path / "p.json"
    init_progress(f, _items())
    s = summarize(load_progress(f))
    assert s["total"] == 3 and s["done"] == 0 and not s["all_finished"]

    set_item(f, "1.1", "doing", "扫单核对")
    data = set_item(f, "1.1", "pass", "默认数 3", evidence=["a.jpg"])
    it = data["items"][0]
    assert it["status"] == "pass" and it["evidence"] == ["a.jpg"] and it["started_at"]
    set_item(f, "1.2", "fail", "前端未拦截")
    s = summarize(load_progress(f))
    assert s["done"] == 2 and s["counts"]["fail"] == 1 and s["current"]["id"] == "1.2"
    line = summary_line(load_progress(f))
    assert line.startswith("自测 2/3") and "失败 1" in line and "前端未拦截" in line

    # 未知编号自动追加；非法状态报错
    set_item(f, "3.1", "skip", "依赖三方", scenario="异常页", title="导出列")
    assert summarize(load_progress(f))["total"] == 4
    with pytest.raises(ValueError):
        set_item(f, "1.1", "ok")


def test_init_rejects_duplicate_and_empty(tmp_path):
    with pytest.raises(ValueError):
        init_progress(tmp_path / "p.json", [])
    with pytest.raises(ValueError):
        init_progress(tmp_path / "p.json", _items() + [_items()[0]])


def test_cli_roundtrip(tmp_path):
    f = tmp_path / "docs" / "selftest-progress.json"
    stdin = "0.1|准备|起服务\n1.1|配货包装|默认数正确\n"
    r = subprocess.run(
        [sys.executable, str(CLI), "--file", str(f), "init"],
        input=stdin, capture_output=True, text=True,
    )
    assert r.returncode == 0, r.stderr
    assert "0/2" in r.stdout
    r = subprocess.run(
        [sys.executable, str(CLI), "--file", str(f), "set", "0.1", "pass", "已启动",
         "--evidence", "x.jpg"],
        capture_output=True, text=True,
    )
    assert r.returncode == 0 and "1/2" in r.stdout
    r = subprocess.run(
        [sys.executable, str(CLI), "--file", str(f), "set", "1.1", "bogus"],
        capture_output=True, text=True,
    )
    assert r.returncode != 0
    assert load_progress(f)["items"][0]["evidence"] == ["x.jpg"]


class _Clock:
    def __init__(self, t: float) -> None:
        self.t = t

    def __call__(self) -> float:
        return self.t


def _touch(f: Path, ts: float) -> None:
    os.utime(f, (ts, ts))


def test_watcher_item_alerts_dedup(tmp_path):
    f = tmp_path / "p.json"
    clock = _Clock(1000.0)
    changes, alerts = [], []
    w = SelftestProgressWatcher(
        f, stall_alert_min=5, clock=clock,
        on_change=lambda line, s: changes.append(line),
        on_alert=lambda kind, p: alerts.append((kind, p)),
    )
    init_progress(f, _items())
    _touch(f, 1000)
    w.check_once()
    assert len(changes) == 1 and not alerts

    set_item(f, "1.1", "investigating", "未弹二次确认")
    _touch(f, 1010)
    w.check_once()
    assert [a[0] for a in alerts] == ["item"]
    assert alerts[0][1]["item"]["id"] == "1.1"

    # 内容不变不重复告警；同状态重复打卡也不重复
    w.check_once()
    set_item(f, "1.1", "investigating", "继续查前端")
    _touch(f, 1020)
    w.check_once()
    assert len(alerts) == 1

    # 转为 fail 再告警一次
    set_item(f, "1.1", "fail", "确认缺陷")
    _touch(f, 1030)
    w.check_once()
    assert len(alerts) == 2 and alerts[1][1]["item"]["status"] == "fail"


def test_watcher_stall_alert_once_and_reset(tmp_path):
    f = tmp_path / "p.json"
    clock = _Clock(1000.0)
    alerts = []
    w = SelftestProgressWatcher(
        f, stall_alert_min=5, clock=clock,
        on_alert=lambda kind, p: alerts.append((kind, p)),
    )
    # 从未打卡：从启动时间起算
    clock.t = 1000 + 299
    w.check_once()
    assert not alerts
    clock.t = 1000 + 300
    w.check_once()
    assert alerts[-1][0] == "stall" and alerts[-1][1]["never_started"] is True
    clock.t = 1000 + 900
    w.check_once()
    assert len(alerts) == 1  # 同一次卡住只告警一次

    # 打卡后重置，再超时再告警
    init_progress(f, _items())
    _touch(f, 2000)
    clock.t = 2000 + 10
    w.check_once()
    assert len(alerts) == 1
    clock.t = 2000 + 301
    w.check_once()
    assert len(alerts) == 2 and alerts[-1][1]["never_started"] is False


def test_watcher_no_stall_when_all_finished_or_disabled(tmp_path):
    f = tmp_path / "p.json"
    init_progress(f, _items()[:1])
    set_item(f, "1.1", "pass")
    _touch(f, 1000)
    clock = _Clock(1000 + 3600)
    alerts = []
    w = SelftestProgressWatcher(f, stall_alert_min=5, clock=clock,
                                on_alert=lambda k, p: alerts.append(k))
    w.check_once()
    assert alerts == []

    w2 = SelftestProgressWatcher(tmp_path / "none.json", stall_alert_min=0, clock=clock,
                                 on_alert=lambda k, p: alerts.append(k))
    w2.check_once()
    assert alerts == []
