"""AI 套餐额度解析、低频缓存、降级与 FastAPI 接口测试。"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict

import pytest
from fastapi.testclient import TestClient

from mt_pipeline.app import create_app
from mt_pipeline.config import AppConfig, NotificationsConfig, PathsConfig, QuotaConfig
from mt_pipeline.quotas import (
    QuotaService,
    parse_agy_quota_payload,
    parse_claude_quota_payload,
)


def test_parse_claude_quota_payload() -> None:
    now = datetime(2026, 12, 14, 1, 52, 0, tzinfo=timezone.utc)
    raw = {
        "five_hour": {
            "utilization": 20.0,
            "utilization_precise": 19.1,
            "resets_at": "2026-12-14T03:00:00+00:00",
        },
        "seven_day": {
            "utilization": 88.0,
            "utilization_precise": 88.4,
            "resets_at": "2026-12-19T01:00:00+00:00",
        },
        "seven_day_opus": None,
        "extra_usage": {"is_enabled": False},
    }
    res = parse_claude_quota_payload(raw, plan="pro", now=now)
    assert res["provider"] == "claude"
    assert res["plan"] == "pro"
    assert res["ok"] is True
    buckets = res["groups"][0]["buckets"]
    assert len(buckets) == 2

    b5 = buckets[0]
    assert b5["id"] == "five_hour"
    assert b5["used_pct"] == 19.1
    assert b5["remaining_pct"] == 80.9
    assert b5["status"] == "ok"
    assert "1小时8分" in b5["reset_in_text"]

    b7 = buckets[1]
    assert b7["id"] == "seven_day"
    assert b7["used_pct"] == 88.4
    assert b7["remaining_pct"] == 11.6
    assert b7["status"] == "critical"


def test_parse_agy_quota_payload_orders_5h_before_weekly() -> None:
    now = datetime(2026, 12, 14, 1, 52, 0, tzinfo=timezone.utc)
    raw = {
        "status": "SUCCESS",
        "command": {
            "name": "usage",
            "data": {
                "groups": [
                    {
                        "name": "Gemini Models",
                        "description": "Gemini 4 Neon",
                        "buckets": [
                            {
                                "id": "gemini-weekly",
                                "window": "weekly",
                                "remaining_fraction": 0.9826,
                                "reset_time": "2026-12-21T01:37:42Z",
                            },
                            {
                                "id": "gemini-5h",
                                "window": "5h",
                                "remaining_fraction": 0.25,
                                "reset_time": "2026-12-14T03:00:24Z",
                            },
                        ],
                    },
                    {
                        "name": "Claude and GPT models",
                        "description": "Claude Opus 5.5",
                        "buckets": [
                            {
                                "id": "3p-5h",
                                "window": "5h",
                                "remaining_fraction": 1,
                            },
                        ],
                    },
                ]
            },
        },
    }
    res = parse_agy_quota_payload(raw, now=now)
    assert res["provider"] == "agy"
    assert len(res["groups"]) == 2
    g0_buckets = res["groups"][0]["buckets"]
    assert [b["window"] for b in g0_buckets] == ["5h", "weekly"]
    assert g0_buckets[0]["remaining_pct"] == 25.0
    assert g0_buckets[0]["status"] == "warn"
    assert g0_buckets[1]["remaining_pct"] == 98.3

    g1_bucket = res["groups"][1]["buckets"][0]
    assert g1_bucket["remaining_pct"] == 100.0
    assert g1_bucket["reset_in_text"] == "满额"


def test_quota_service_cache_ttl_manual_throttle_and_stale_fallback() -> None:
    now_holder = [1000.0]
    calls = {"claude": 0, "agy": 0}
    fail_claude = [False]

    def fake_claude(_cfg: QuotaConfig) -> Dict[str, Any]:
        calls["claude"] += 1
        if fail_claude[0]:
            raise RuntimeError("HTTP 429")
        return {
            "provider": "claude",
            "title": "Claude",
            "plan": "pro",
            "groups": [{"name": "订阅额度", "buckets": [{"id": "five_hour", "remaining_pct": 80.0}]}],
        }

    def fake_agy(_cfg: QuotaConfig) -> Dict[str, Any]:
        calls["agy"] += 1
        return {
            "provider": "agy",
            "title": "Antigravity (AGY)",
            "plan": "",
            "groups": [{"name": "Gemini 模型池", "buckets": [{"id": "gemini-5h", "remaining_pct": 95.0}]}],
        }

    cfg = AppConfig(
        quotas=QuotaConfig(
            enabled=True,
            cache_ttl_sec=600,
            min_manual_interval_sec=15,
            providers=["claude", "agy"],
        )
    )
    svc = QuotaService(
        cfg,
        fetchers={"claude": fake_claude, "agy": fake_agy},
        clock=lambda: now_holder[0],
    )

    # 首次实时抓取
    r1 = svc.get_quotas(refresh=False)
    assert r1["from_cache"] is False
    assert calls == {"claude": 1, "agy": 1}

    # 300 秒内命中 10 分钟缓存
    now_holder[0] += 300.0
    r2 = svc.get_quotas(refresh=False)
    assert r2["from_cache"] is True
    assert r2["next_refresh_in_sec"] == 300
    assert calls == {"claude": 1, "agy": 1}

    # 超过 600 秒自动刷新；同时模拟 claude 失败，应保留上次快照并标 stale
    now_holder[0] += 305.0
    fail_claude[0] = True
    r3 = svc.get_quotas(refresh=False)
    assert r3["from_cache"] is False
    assert calls == {"claude": 2, "agy": 2}
    claude_item = next(p for p in r3["providers"] if p["provider"] == "claude")
    assert claude_item["ok"] is False
    assert claude_item["stale"] is True
    assert "429" in claude_item["error"]
    assert len(claude_item["groups"]) == 1

    # 5 秒内连续点击强制刷新被防抖拦截，不打上游
    now_holder[0] += 5.0
    r4 = svc.get_quotas(refresh=True)
    assert r4["from_cache"] is True
    assert r4.get("throttled") is True
    assert calls == {"claude": 2, "agy": 2}

    # 切为仅手动刷新（0），即使过了 1 小时不传 refresh=True 仍复用缓存
    svc.update_cache_ttl(0)
    now_holder[0] += 3600.0
    r5 = svc.get_quotas(refresh=False)
    assert r5["from_cache"] is True
    assert r5["cache_ttl_sec"] == 0
    assert calls == {"claude": 2, "agy": 2}

    # 非法 TTL 校验
    with pytest.raises(ValueError):
        svc.update_cache_ttl(30)


def test_quota_api_endpoints(tmp_path: Path) -> None:
    cfg = AppConfig(
        paths=PathsConfig(
            db_path=str(tmp_path / "pipeline.db"),
            log_dir=str(tmp_path / "logs"),
            agent_workspace_root=str(tmp_path / "ws"),
            templates_dir=str(tmp_path / "tpl"),
        ),
        notifications=NotificationsConfig(enabled=False),
        quotas=QuotaConfig(enabled=True, cache_ttl_sec=600, min_manual_interval_sec=0),
    )
    app = create_app(cfg)
    app.state.ctx.quota_service = QuotaService(
        cfg,
        fetchers={
            "claude": lambda _: {
                "provider": "claude",
                "title": "Claude",
                "plan": "pro",
                "groups": [{"name": "订阅额度", "buckets": []}],
            },
            "codex": lambda _: {"provider": "codex", "title": "Codex", "groups": []},
            "agy": lambda _: {
                "provider": "agy",
                "title": "Antigravity (AGY)",
                "plan": "",
                "groups": [{"name": "Gemini 模型池", "buckets": []}],
            },
        },
    )
    client = TestClient(app)

    h = client.get("/api/health")
    assert h.status_code == 200
    assert h.json()["quotas"]["cache_ttl_sec"] == 600

    q1 = client.get("/api/quotas")
    assert q1.status_code == 200
    body = q1.json()
    assert body["from_cache"] is False
    assert [p["provider"] for p in body["providers"]] == ["claude", "agy", "codex"]

    q2 = client.get("/api/quotas")
    assert q2.status_code == 200
    assert q2.json()["from_cache"] is True

    upd = client.post("/api/quotas/config", json={"cache_ttl_sec": 300})
    assert upd.status_code == 200
    assert upd.json()["cache_ttl_sec"] == 300

    bad = client.post("/api/quotas/config", json={"cache_ttl_sec": 10})
    assert bad.status_code == 400
