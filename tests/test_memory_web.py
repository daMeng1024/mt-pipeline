"""本地记忆库看板页签配置开关、按需拉起与同源反代测试（零真实进程/网络/sleep）。"""
from __future__ import annotations

import io
import json
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from fastapi import FastAPI
from fastapi.testclient import TestClient

from mt_pipeline.app import create_app
from mt_pipeline.config import (
    AppConfig,
    DingTalkControlConfig,
    MemoryWebConfig,
    MrWatchConfig,
    NotificationsConfig,
    PathsConfig,
    ProductQAConfig,
)
from mt_pipeline.memory_web import (
    MemoryWebProxy,
    build_memory_router,
    detect_agent_memory_status,
)


class FakeResp:
    def __init__(self, status: int, body: bytes) -> None:
        self.status = status
        self._body = body

    def read(self) -> bytes:
        return self._body

    def __enter__(self) -> "FakeResp":
        return self

    def __exit__(self, *args: Any) -> None:
        return None


class FakeOpener:
    def __init__(self) -> None:
        self.online = False
        self.requests: List[Tuple[str, str, Dict[str, str], Optional[bytes]]] = []

    def open(self, req: Any, timeout: float = 10.0) -> FakeResp:
        method = req.get_method()
        url = req.full_url
        headers = {k.lower(): v for k, v in req.header_items()}
        self.requests.append((method, url, headers, req.data))
        if not self.online:
            raise OSError("connection refused")
        if url.endswith("/"):
            html = (
                "<!doctype html><html><head><title>mem</title></head>"
                '<body><script>api("/api/overview");fetch("/api/action");</script></body></html>'
            )
            return FakeResp(200, html.encode("utf-8"))
        if "/api/overview" in url:
            return FakeResp(200, b'{"chunks": 3200}')
        if "/api/search" in url:
            return FakeResp(200, json.dumps({"url": url}).encode("utf-8"))
        if url.endswith("/api/action") and method == "POST":
            if headers.get("x-mem-web") != "1":
                return FakeResp(403, b'{"ok": false}')
            return FakeResp(200, b'{"ok": true}')
        return FakeResp(404, b'{"error": "not found"}')


class FakeProc:
    def __init__(self, on_spawn: Any = None, exit_code: Optional[int] = None, err: str = "") -> None:
        self._rc = exit_code
        self.stderr = io.StringIO(err)
        self.terminated = False
        if on_spawn:
            on_spawn()

    def poll(self) -> Optional[int]:
        return self._rc

    def terminate(self) -> None:
        self.terminated = True
        self._rc = 0

    def wait(self, timeout: float = 2.0) -> int:
        return 0


def _minimal_app_config(tmp_path: Path, memory_enabled: bool) -> AppConfig:
    return AppConfig(
        paths=PathsConfig(
            db_path=str(tmp_path / "mt.db"),
            workspace_root=str(tmp_path / "ws"),
        ),
        notifications=NotificationsConfig(enabled=False),
        dingtalk_control=DingTalkControlConfig(enabled=False),
        product_qa=ProductQAConfig(enabled=False),
        mr_watch=MrWatchConfig(enabled=False),
        memory_web=MemoryWebConfig(enabled=memory_enabled, port=18770),
    )


def test_feature_toggle_controls_health_and_routes(tmp_path: Path) -> None:
    cfg_off = _minimal_app_config(tmp_path / "off", memory_enabled=False)
    client_off = TestClient(create_app(cfg_off))
    h_off = client_off.get("/api/health").json()
    assert h_off["features"]["memory_web"] is False
    assert client_off.get("/api/memory/status").status_code == 404

    cfg_on = _minimal_app_config(tmp_path / "on", memory_enabled=True)
    assert cfg_on.memory_web.enabled is True
    client_on = TestClient(create_app(cfg_on))
    h_on = client_on.get("/api/health").json()
    assert h_on["features"]["memory_web"] is True


def test_detect_agent_memory_status_redacts_secrets(tmp_path: Path) -> None:
    (tmp_path / ".claude").mkdir()
    (tmp_path / ".claude" / "settings.json").write_text(
        json.dumps(
            {
                "env": {
                    "CLAUDE_CODE_DISABLE_AUTO_MEMORY": "1",
                    "ANTHROPIC_AUTH_TOKEN": "top-secret-value",
                },
                "hooks": {"SessionStart": [{"command": "bash /x/inject-on-start.sh"}]},
            }
        ),
        encoding="utf-8",
    )
    agy_dir = tmp_path / ".gemini" / "config" / "plugins" / "wsl2"
    agy_dir.mkdir(parents=True)
    (agy_dir / "hooks.json").write_text('{"cmd": "agy-memory-inject.sh"}', encoding="utf-8")
    (tmp_path / ".codex").mkdir()
    (tmp_path / ".codex" / "hooks.json").write_text('{"cmd": "inject-on-start.sh"}', encoding="utf-8")

    st = detect_agent_memory_status(tmp_path)
    dumped = json.dumps(st)
    assert "top-secret-value" not in dumped
    assert st["claude"] == {"native_auto_memory_off": True, "local_hook": True}
    assert st["agy"] == {"native_auto_memory": "none", "local_hook": True}
    assert st["codex"] == {"local_hook": True}


def test_lazy_spawn_rewrite_and_proxy_security(tmp_path: Path) -> None:
    fake_bin = tmp_path / ".local" / "bin"
    fake_bin.mkdir(parents=True)
    mem_exe = fake_bin / "mem"
    mem_exe.write_text("#!/bin/sh\n", encoding="utf-8")

    opener = FakeOpener()
    spawned: List[List[str]] = []
    procs: List[FakeProc] = []
    now = [100.0]

    def fake_popen(cmd: List[str], **kw: Any) -> FakeProc:
        spawned.append(cmd)
        p = FakeProc(on_spawn=lambda: setattr(opener, "online", True))
        procs.append(p)
        return p

    def fake_wait(dt: float) -> None:
        now[0] += dt

    proxy = MemoryWebProxy(
        mem_bin="nonexistent-mem-cmd",
        host="127.0.0.1",
        port=18770,
        home_dir=tmp_path,
        opener=opener,
        popen_fn=fake_popen,
        clock=lambda: now[0],
        wait_fn=fake_wait,
    )
    app = FastAPI()
    app.include_router(build_memory_router(proxy))
    client = TestClient(app)

    # 首次访问按需拉起一次，后续复用不重复拉起
    r_status = client.get("/api/memory/status")
    assert r_status.status_code == 200
    assert len(spawned) == 1
    assert spawned[0] == [str(mem_exe), "web", "--host", "127.0.0.1", "--port", "18770"]

    r_html = client.get("/api/memory/panel")
    assert r_html.status_code == 200
    assert '"/api/memory/api/overview"' in r_html.text
    assert '"/api/memory/api/action"' in r_html.text
    assert len(spawned) == 1

    # GET 白名单与参数透传
    r_search = client.get("/api/memory/api/search?q=shopee&k=8")
    assert r_search.status_code == 200
    assert "q=shopee&k=8" in r_search.json()["url"]
    assert client.get("/api/memory/api/evil").status_code == 404

    # POST 写操作必须携带 X-Mem-Web: 1
    assert client.post("/api/memory/api/action", json={"action": "sync"}).status_code == 403
    r_act = client.post(
        "/api/memory/api/action",
        json={"action": "sync"},
        headers={"X-Mem-Web": "1"},
    )
    assert r_act.status_code == 200 and r_act.json()["ok"] is True

    proxy.close()
    assert procs[0].terminated is True


def test_spawn_failure_returns_502(tmp_path: Path) -> None:
    fake_bin = tmp_path / ".local" / "bin"
    fake_bin.mkdir(parents=True)
    (fake_bin / "mem").write_text("#!/bin/sh\n", encoding="utf-8")

    now = [0.0]
    proxy = MemoryWebProxy(
        mem_bin="nonexistent-mem-cmd",
        home_dir=tmp_path,
        opener=FakeOpener(),
        popen_fn=lambda cmd, **kw: FakeProc(exit_code=1, err="索引库不存在"),
        clock=lambda: now[0],
        wait_fn=lambda dt: now.__setitem__(0, now[0] + dt),
    )
    app = FastAPI()
    app.include_router(build_memory_router(proxy))
    client = TestClient(app)

    resp = client.get("/api/memory/status")
    assert resp.status_code == 502
    assert "索引库不存在" in resp.json()["detail"]
