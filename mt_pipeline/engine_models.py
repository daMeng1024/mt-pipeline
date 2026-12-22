"""各 AI 引擎可选模型与思考强度目录（从 CLI 实时拉取 + 缓存，失败降级为空列表）。"""

from __future__ import annotations

import json
import re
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
CODEX_DEFAULT_EFFORTS = ["none", "minimal", "low", "medium", "high", "xhigh", "max", "ultra"]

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
        if m.get("visibility") == "hide":
            continue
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


def _slug_tokens(text: str) -> List[str]:
    return re.findall(r"[a-z0-9]+", (text or "").lower())


def resolve_model_in_catalog(
    engine: str,
    raw_model: str,
    models: List[Dict[str, Any]],
) -> Dict[str, Any]:
    """将配置的模型名对齐为 CLI 稳定模型 ID；若目录非空且无法识别则快速失败阻断（绝不静默换模型）。"""
    eng = (engine or "").strip().lower()
    raw = (raw_model or "").strip()
    if not raw or eng not in ("agy", "codex") or not models:
        return {
            "ok": True,
            "resolved_model": raw,
            "matched_by": "passthrough",
            "error": "",
        }

    # 1. 精确匹配稳定 ID
    for m in models:
        mid = str(m.get("id") or "").strip()
        if mid == raw:
            return {"ok": True, "resolved_model": mid, "matched_by": "id", "error": ""}

    # 2. 忽略大小写匹配 ID 或当前显示名（统一归一为稳定 ID）
    raw_low = raw.lower()
    for m in models:
        mid = str(m.get("id") or "").strip()
        mname = str(m.get("name") or "").strip()
        if mid.lower() == raw_low or (mname and mname.lower() == raw_low):
            return {"ok": True, "resolved_model": mid, "matched_by": "name", "error": ""}

    # 3. 词元归一化匹配（如旧显示名 "Gemini 4 Neon (High)" -> "gemini-4-neon-high" 精确命中底层稳定 ID）
    raw_toks = _slug_tokens(raw)
    raw_slug = "-".join(raw_toks)
    if raw_slug:
        slug_hits = [
            m
            for m in models
            if "-".join(_slug_tokens(str(m.get("id") or ""))) == raw_slug
            or "-".join(_slug_tokens(str(m.get("name") or ""))) == raw_slug
        ]
        if len(slug_hits) == 1:
            return {
                "ok": True,
                "resolved_model": str(slug_hits[0]["id"]).strip(),
                "matched_by": "legacy_slug",
                "error": "",
            }

    # 4. AGY 显示名省去版本号兼容（仅在候选模型未声明冲突版本号且唯一命中时对齐，严禁跨代换模型）
    raw_alpha = [t for t in raw_toks if not t.isdigit()]
    raw_digits = [t for t in raw_toks if t.isdigit()]
    if eng == "agy" and raw_alpha:
        alias_hits: List[Dict[str, Any]] = []
        for m in models:
            id_toks = _slug_tokens(str(m.get("id") or ""))
            name_toks = _slug_tokens(str(m.get("name") or ""))
            cand_alpha_id = [t for t in id_toks if not t.isdigit()]
            cand_alpha_name = [t for t in name_toks if not t.isdigit()]
            if raw_alpha != cand_alpha_id and (not cand_alpha_name or raw_alpha != cand_alpha_name):
                continue
            cand_digits = [t for t in id_toks if t.isdigit()] or [t for t in name_toks if t.isdigit()]
            if raw_digits and cand_digits and raw_digits != cand_digits:
                continue
            alias_hits.append(m)
        if len(alias_hits) == 1:
            return {
                "ok": True,
                "resolved_model": str(alias_hits[0]["id"]).strip(),
                "matched_by": "legacy_alias",
                "error": "",
            }

    preview_items = [
        f"{m['id']} ({m['name']})"
        if m.get("name") and m["name"] != m["id"]
        else str(m["id"])
        for m in models[:10]
    ]
    more_suffix = f" 等共 {len(models)} 个" if len(models) > 10 else ""
    err = (
        f"{eng} 模型不可用：配置的模型 \"{raw}\" 不在当前 CLI 可用列表中（已快速失败阻断，未自动切换模型）。"
        f"请在「预算与引擎」弹窗或 config.yaml 中改用稳定模型 ID；当前可用：{', '.join(preview_items)}{more_suffix}"
    )
    return {
        "ok": False,
        "resolved_model": "",
        "matched_by": "",
        "error": err,
        "available_models": list(models),
    }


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

    def resolve_model(self, engine: str, raw_model: str) -> Dict[str, Any]:
        """校验并归一化模型标识；若命中旧缓存未识别，自动强刷一次 CLI 模型目录再做最终判定。"""
        eng = (engine or "").strip().lower()
        raw = (raw_model or "").strip()
        if not raw or eng not in ("agy", "codex"):
            return {
                "ok": True,
                "resolved_model": raw,
                "matched_by": "passthrough",
                "error": "",
            }
        with self._lock:
            was_cached = (
                self._cache is not None
                and self.clock() - self._cached_at < self.ttl_sec
            )
        snap = self.get(refresh=False)
        models = (snap.get(eng) or {}).get("models") or []
        res = resolve_model_in_catalog(eng, raw, models)
        if not res["ok"] and was_cached:
            snap2 = self.get(refresh=True)
            models2 = (snap2.get(eng) or {}).get("models") or []
            if models2:
                res = resolve_model_in_catalog(eng, raw, models2)
        return res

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
