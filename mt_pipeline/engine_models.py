"""各 AI 引擎可选模型与思考强度目录（从 CLI 实时拉取 + 缓存，失败降级为空列表）。"""

from __future__ import annotations

import json
import subprocess
import threading
import time
from typing import Any, Callable, Dict, List, Optional

# claude 没有列模型命令：内置官方别名（也可在前端手填完整模型名）
CLAUDE_MODEL_ALIASES = [
    {"id": "opus", "name": "opus（最新 Opus）"},
    {"id": "sonnet", "name": "sonnet（最新 Sonnet）"},
    {"id": "fable", "name": "fable"},
]
CLAUDE_EFFORTS = ["low", "medium", "high", "xhigh", "max"]
AGY_EFFORTS = ["none", "low", "medium", "high", "xhigh", "max"]
CODEX_DEFAULT_EFFORTS = ["none", "minimal", "low", "medium", "high", "xhigh", "max"]

Runner = Callable[[List[str], int], str]


def _default_runner(cmd: List[str], timeout: int) -> str:
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    if proc.returncode != 0:
        raise RuntimeError((proc.stderr or proc.stdout or f"exit={proc.returncode}").strip()[:200])
    return proc.stdout or ""


def parse_agy_models(text: str) -> List[Dict[str, str]]:
    """解析 `agy models` 输出：每行 `<id>\\t<显示名>`，跳过提示行。"""
    out: List[Dict[str, str]] = []
    for ln in (text or "").splitlines():
        if "\t" not in ln:
            continue
        mid, name = ln.split("\t", 1)
        mid, name = mid.strip(), name.strip()
        if mid and " " not in mid:
            out.append({"id": mid, "name": name or mid})
    return out


def parse_codex_models(text: str) -> Dict[str, Any]:
    """解析 `codex debug models` JSON：返回模型列表与所有模型支持的强度并集（保持出现顺序）。"""
    data = json.loads(text or "{}")
    models: List[Dict[str, Any]] = []
    efforts: List[str] = []
    for m in data.get("models") or []:
        slug = str(m.get("slug") or "").strip()
        if not slug:
            continue
        levels = [
            str(x.get("effort") or "").strip()
            for x in (m.get("supported_reasoning_levels") or [])
            if x.get("effort")
        ]
        for lv in levels:
            if lv not in efforts:
                efforts.append(lv)
        models.append(
            {
                "id": slug,
                "name": str(m.get("display_name") or slug),
                "efforts": levels,
                "default_effort": str(m.get("default_reasoning_level") or ""),
            }
        )
    return {"models": models, "efforts": efforts or list(CODEX_DEFAULT_EFFORTS)}


class EngineModelCatalog:
    def __init__(
        self,
        *,
        ttl_sec: int = 600,
        runner: Optional[Runner] = None,
        clock: Callable[[], float] = time.time,
        agy_bin: str = "agy",
    ) -> None:
        self.ttl_sec = ttl_sec
        self.runner = runner or _default_runner
        self.clock = clock
        self.agy_bin = agy_bin
        self._lock = threading.Lock()
        self._cache: Optional[Dict[str, Any]] = None
        self._cached_at = 0.0

    def get(self, refresh: bool = False) -> Dict[str, Any]:
        with self._lock:
            if (
                not refresh
                and self._cache is not None
                and self.clock() - self._cached_at < self.ttl_sec
            ):
                return self._cache
        data = self._fetch()
        with self._lock:
            self._cache = data
            self._cached_at = self.clock()
        return data

    def _fetch(self) -> Dict[str, Any]:
        result: Dict[str, Any] = {
            "claude": {"models": list(CLAUDE_MODEL_ALIASES), "efforts": list(CLAUDE_EFFORTS), "error": ""},
            "agy": {"models": [], "efforts": list(AGY_EFFORTS), "error": ""},
            "codex": {"models": [], "efforts": list(CODEX_DEFAULT_EFFORTS), "error": ""},
            "mock": {"models": [], "efforts": [], "error": ""},
            "fetched_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        }
        try:
            result["agy"]["models"] = parse_agy_models(self.runner([self.agy_bin, "models"], 30))
        except Exception as exc:
            result["agy"]["error"] = f"agy models 拉取失败: {exc}"[:240]
        try:
            parsed = parse_codex_models(self.runner(["codex", "debug", "models"], 30))
            result["codex"]["models"] = parsed["models"]
            result["codex"]["efforts"] = parsed["efforts"]
        except Exception as exc:
            result["codex"]["error"] = f"codex debug models 拉取失败: {exc}"[:240]
        return result
