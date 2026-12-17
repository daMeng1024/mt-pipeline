"""本地记忆库看板页签：按需拉起本机 `mem web` 并提供同源反向代理（0 AI 额度）。"""
from __future__ import annotations

import atexit
import json
import shutil
import subprocess
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Callable, Dict, Optional, Tuple

from fastapi import APIRouter, HTTPException, Request, Response
from fastapi.responses import HTMLResponse

from mt_pipeline.config import AppConfig

ALLOWED_GET_ENDPOINTS = frozenset(
    {"overview", "search", "term", "hotwords", "memories", "doc", "review"}
)

_EMBED_STYLE = """<style>
@media (prefers-color-scheme: dark) {
  :root {
    --bg: #f6f7f9; --panel: #ffffff; --panel-2: #f1f3f6; --line: #e2e5ea;
    --text: #1d2330; --muted: #677085; --faint: #9aa2b1;
    --accent: #2f6fde; --accent-soft: #e6eefc;
    --l1: #2f6fde; --l2: #17a37a; --l3: #c27a12;
    --ok: #17a37a; --warn: #c27a12; --bad: #d1453b;
    --mark: #fff0a8; --mark-text: #1d2330;
    --shadow: 0 1px 2px rgba(20, 30, 50, .06);
  }
}
header.top h1 { display: none; }
</style>"""


def _direct_opener() -> urllib.request.OpenerDirector:
    # 绕过本机 HTTP(S)_PROXY 环境变量，确保 127.0.0.1 回环直连
    return urllib.request.build_opener(urllib.request.ProxyHandler({}))


def detect_agent_memory_status(home: Optional[Path] = None) -> Dict[str, Any]:
    """只读检查 Claude / AGY / Codex 的记忆开关与本地记忆 Hook 挂载状态（不回显任何敏感值）。"""
    base = home or Path.home()
    claude_auto_off = False
    claude_hook = False
    claude_cfg = base / ".claude" / "settings.json"
    if claude_cfg.is_file():
        try:
            raw = json.loads(claude_cfg.read_text(encoding="utf-8"))
            env = raw.get("env") or {}
            claude_auto_off = str(env.get("CLAUDE_CODE_DISABLE_AUTO_MEMORY", "")) == "1"
            claude_hook = "inject-on-start.sh" in json.dumps(raw.get("hooks") or {})
        except Exception:
            pass

    agy_hook = False
    agy_cfg = base / ".gemini" / "config" / "plugins" / "wsl2" / "hooks.json"
    if agy_cfg.is_file():
        try:
            agy_hook = "agy-memory-inject.sh" in agy_cfg.read_text(encoding="utf-8")
        except Exception:
            pass

    codex_hook = False
    codex_cfg = base / ".codex" / "hooks.json"
    if codex_cfg.is_file():
        try:
            codex_hook = "inject-on-start.sh" in codex_cfg.read_text(encoding="utf-8")
        except Exception:
            pass

    return {
        "claude": {"native_auto_memory_off": claude_auto_off, "local_hook": claude_hook},
        "agy": {"native_auto_memory": "none", "local_hook": agy_hook},
        "codex": {"local_hook": codex_hook},
    }


class MemoryWebProxy:
    def __init__(
        self,
        mem_bin: str = "mem",
        host: str = "127.0.0.1",
        port: int = 8770,
        startup_timeout: float = 6.0,
        home_dir: Optional[Path] = None,
        opener: Optional[urllib.request.OpenerDirector] = None,
        popen_fn: Callable[..., Any] = subprocess.Popen,
        clock: Callable[[], float] = time.monotonic,
        wait_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self.mem_bin = mem_bin
        self.host = host
        self.port = port
        self.startup_timeout = startup_timeout
        self.home_dir = home_dir
        self._opener = opener or _direct_opener()
        self._popen = popen_fn
        self._clock = clock
        self._wait = wait_fn
        self._lock = threading.Lock()
        self._proc: Optional[Any] = None
        atexit.register(self.close)

    @classmethod
    def from_config(cls, cfg: AppConfig) -> "MemoryWebProxy":
        mc = cfg.memory_web
        return cls(mem_bin=mc.mem_bin, host=mc.host, port=mc.port)

    @property
    def base_url(self) -> str:
        return f"http://{self.host}:{self.port}"

    def _resolve_bin(self) -> str:
        found = shutil.which(self.mem_bin)
        if found:
            return found
        fallback = (self.home_dir or Path.home()) / ".local" / "bin" / "mem"
        if fallback.is_file():
            return str(fallback)
        raise RuntimeError(f"未找到 mem 可执行文件: {self.mem_bin}")

    def _http(
        self,
        method: str,
        path: str,
        body: Optional[bytes] = None,
        headers: Optional[Dict[str, str]] = None,
        timeout: float = 20.0,
    ) -> Tuple[int, bytes]:
        req = urllib.request.Request(
            f"{self.base_url}{path}", data=body, headers=headers or {}, method=method
        )
        try:
            with self._opener.open(req, timeout=timeout) as resp:
                return resp.status, resp.read()
        except urllib.error.HTTPError as exc:
            return exc.code, exc.read()

    def _probe(self) -> bool:
        try:
            code, _ = self._http("GET", "/api/overview", timeout=0.8)
            return code == 200
        except Exception:
            return False

    def ensure_running(self) -> None:
        if self._probe():
            return
        with self._lock:
            if self._probe():
                return
            if self._proc is None or self._proc.poll() is not None:
                cmd = [
                    self._resolve_bin(),
                    "web",
                    "--host",
                    self.host,
                    "--port",
                    str(self.port),
                ]
                self._proc = self._popen(
                    cmd,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.PIPE,
                    text=True,
                )
            deadline = self._clock() + self.startup_timeout
            while self._clock() < deadline:
                if self._probe():
                    return
                if self._proc is not None and self._proc.poll() is not None:
                    err = ""
                    if getattr(self._proc, "stderr", None):
                        err = (self._proc.stderr.read() or "").strip()
                    raise RuntimeError(f"mem web 启动失败: {err or self._proc.returncode}")
                self._wait(0.1)
            raise RuntimeError(f"mem web 启动超时（{self.base_url}）")

    def render_panel_html(self) -> str:
        self.ensure_running()
        code, raw = self._http("GET", "/")
        if code != 200:
            raise RuntimeError(f"读取 mem web 页面失败: HTTP {code}")
        html = raw.decode("utf-8", errors="replace").replace('"/api/', '"/api/memory/api/')
        return html.replace("</head>", f"{_EMBED_STYLE}\n</head>", 1)

    def proxy_get(self, name: str, query: str) -> Tuple[int, bytes]:
        if name not in ALLOWED_GET_ENDPOINTS:
            raise KeyError(name)
        self.ensure_running()
        suffix = f"?{query}" if query else ""
        return self._http("GET", f"/api/{name}{suffix}")

    def proxy_action(self, body: bytes) -> Tuple[int, bytes]:
        self.ensure_running()
        return self._http(
            "POST",
            "/api/action",
            body=body,
            headers={"Content-Type": "application/json", "X-Mem-Web": "1"},
            timeout=60.0,
        )

    def close(self) -> None:
        proc = self._proc
        self._proc = None
        if proc is not None and proc.poll() is None:
            try:
                proc.terminate()
                proc.wait(timeout=2)
            except Exception:
                try:
                    proc.kill()
                except Exception:
                    pass


def build_memory_router(proxy: MemoryWebProxy) -> APIRouter:
    router = APIRouter(prefix="/api/memory", tags=["memory"])

    @router.get("/status")
    def memory_status() -> Dict[str, Any]:
        try:
            proxy.ensure_running()
        except Exception as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc
        return {
            "ok": True,
            "upstream": proxy.base_url,
            "agents": detect_agent_memory_status(proxy.home_dir),
        }

    @router.get("/panel", response_class=HTMLResponse, include_in_schema=False)
    def memory_panel() -> HTMLResponse:
        try:
            return HTMLResponse(proxy.render_panel_html())
        except Exception as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    @router.get("/api/{name}")
    def memory_api_get(name: str, request: Request) -> Response:
        if name not in ALLOWED_GET_ENDPOINTS:
            raise HTTPException(status_code=404, detail="unknown memory endpoint")
        try:
            code, data = proxy.proxy_get(name, request.url.query)
        except Exception as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc
        return Response(content=data, status_code=code, media_type="application/json")

    @router.post("/api/action")
    async def memory_api_action(request: Request) -> Response:
        if request.headers.get("x-mem-web") != "1":
            raise HTTPException(status_code=403, detail="missing X-Mem-Web header")
        body = await request.body()
        if len(body) > 65536:
            raise HTTPException(status_code=413, detail="payload too large")
        try:
            code, data = proxy.proxy_action(body)
        except Exception as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc
        return Response(content=data, status_code=code, media_type="application/json")

    return router
