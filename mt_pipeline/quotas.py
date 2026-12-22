"""AI 套餐额度只读查询与低频缓存（Claude OAuth / AGY CLI / Codex CLI，0 AI 额度）。"""

from __future__ import annotations

import json
import subprocess
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

from mt_pipeline.config import AppConfig, QuotaConfig


def _parse_iso_dt(raw: Optional[str]) -> Optional[datetime]:
    text = str(raw or "").strip()
    if not text:
        return None
    try:
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        dt = datetime.fromisoformat(text)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        # 过滤类似 1970-01-01T00:00:00Z 的占位时间
        if dt.year < 2000:
            return None
        return dt
    except ValueError:
        return None


def format_reset_info(
    raw_iso: Optional[str],
    now: Optional[datetime] = None,
) -> Tuple[str, str]:
    """将 ISO 重置时间格式化为（本地时间短文本, 距今倒计时文本）。"""
    dt = _parse_iso_dt(raw_iso)
    if dt is None:
        return "", ""
    local_now = (now or datetime.now().astimezone()).astimezone()
    local_dt = dt.astimezone(local_now.tzinfo)

    if local_dt.date() == local_now.date():
        local_text = f"今天 {local_dt.strftime('%H:%M')}"
    else:
        local_text = local_dt.strftime("%m-%d %H:%M")

    delta_sec = int((local_dt - local_now).total_seconds())
    if delta_sec <= 0:
        return local_text, "即将重置"
    days, rem = divmod(delta_sec, 86400)
    hours, rem = divmod(rem, 3600)
    minutes = max(1, rem // 60) if days == 0 and hours == 0 else rem // 60
    if days > 0:
        in_text = f"{days}天{hours}小时" if hours > 0 else f"{days}天"
    elif hours > 0:
        in_text = f"{hours}小时{minutes}分" if minutes > 0 else f"{hours}小时"
    else:
        in_text = f"{minutes}分钟"
    return local_text, in_text


def _severity_from_remaining(remaining_pct: float) -> str:
    if remaining_pct < 15.0:
        return "critical"
    if remaining_pct < 30.0:
        return "warn"
    return "ok"


def _clamp_pct(val: float) -> float:
    return round(max(0.0, min(100.0, float(val))), 1)


def parse_claude_quota_payload(
    payload: Dict[str, Any],
    *,
    plan: str = "",
    now: Optional[datetime] = None,
) -> Dict[str, Any]:
    """将 Anthropic /api/oauth/usage 原始响应规整为统一结构。"""
    window_specs = [
        ("five_hour", "5小时窗口", "5h"),
        ("seven_day", "7天周窗口", "weekly"),
        ("seven_day_sonnet", "7天 Sonnet", "weekly"),
        ("seven_day_opus", "7天 Opus", "weekly"),
    ]
    buckets: List[Dict[str, Any]] = []
    for key, label, win in window_specs:
        item = payload.get(key)
        if not isinstance(item, dict):
            continue
        util_raw = item.get("utilization_precise")
        if util_raw is None:
            util_raw = item.get("utilization")
        if util_raw is None:
            continue
        used_pct = _clamp_pct(float(util_raw))
        remaining_pct = _clamp_pct(100.0 - used_pct)
        reset_at = str(item.get("resets_at") or "")
        reset_local, reset_in = format_reset_info(reset_at, now=now)
        buckets.append(
            {
                "id": key,
                "label": label,
                "window": win,
                "remaining_pct": remaining_pct,
                "used_pct": used_pct,
                "reset_at": reset_at,
                "reset_at_local": reset_local,
                "reset_in_text": reset_in,
                "status": _severity_from_remaining(remaining_pct),
            }
        )

    extra = payload.get("extra_usage") if isinstance(payload.get("extra_usage"), dict) else {}
    extra_enabled = bool(extra.get("is_enabled"))

    return {
        "provider": "claude",
        "title": "Claude",
        "plan": plan or "",
        "ok": True,
        "error": "",
        "stale": False,
        "extra_usage_enabled": extra_enabled,
        "groups": [
            {
                "name": "订阅额度",
                "description": "",
                "buckets": buckets,
            }
        ],
    }


def fetch_claude_quota(
    cfg: QuotaConfig,
    *,
    now: Optional[datetime] = None,
) -> Dict[str, Any]:
    """通过本机 ~/.claude/.credentials.json 的 OAuth Token 只读查询 Claude 5h/7d 额度。"""
    cred_path = Path(cfg.claude_credentials_path).expanduser()
    if not cred_path.exists():
        raise RuntimeError(f"未找到 Claude 凭据文件（{cred_path.name}），请先执行 claude 登录")

    try:
        raw = json.loads(cred_path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise RuntimeError(f"读取 Claude 凭据失败: {exc}") from exc

    oauth = raw.get("claudeAiOauth") if isinstance(raw, dict) else None
    if not isinstance(oauth, dict) or not oauth.get("accessToken"):
        raise RuntimeError("Claude 凭据中缺少 OAuth accessToken（当前可能非订阅登录）")

    token = str(oauth["accessToken"])
    plan = str(oauth.get("subscriptionType") or "").strip()

    req = urllib.request.Request(
        cfg.claude_usage_url,
        headers={
            "Authorization": f"Bearer {token}",
            "anthropic-beta": "oauth-2025-04-20",
            "User-Agent": "claude-code/2.1",
            "Accept": "application/json",
        },
        method="GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=max(3, int(cfg.timeout_sec))) as resp:
            body = resp.read().decode("utf-8", errors="replace")
            payload = json.loads(body)
    except urllib.error.HTTPError as exc:
        if exc.code == 401:
            raise RuntimeError("Claude OAuth 登录已过期（HTTP 401），请在终端运行 claude 刷新登录") from exc
        if exc.code == 429:
            raise RuntimeError("Claude 额度接口限流（HTTP 429），请稍后再刷新") from exc
        raise RuntimeError(f"Claude 额度接口异常（HTTP {exc.code}）") from exc
    except Exception as exc:
        raise RuntimeError(f"请求 Claude 额度接口失败: {exc}") from exc

    if not isinstance(payload, dict):
        raise RuntimeError("Claude 额度接口返回非 JSON 对象")
    return parse_claude_quota_payload(payload, plan=plan, now=now)


def parse_agy_quota_payload(
    payload: Dict[str, Any],
    *,
    now: Optional[datetime] = None,
) -> Dict[str, Any]:
    """将 agy usage --json 原始输出规整为统一结构。"""
    status = str(payload.get("status") or "").upper()
    if status and status != "SUCCESS":
        err = str(payload.get("error") or payload.get("response") or status)
        raise RuntimeError(f"agy usage 返回失败: {err[:200]}")

    cmd_data = ((payload.get("command") or {}).get("data") or {})
    raw_groups = cmd_data.get("groups") if isinstance(cmd_data, dict) else None
    if not isinstance(raw_groups, list):
        raise RuntimeError("agy usage --json 缺少 command.data.groups 字段")

    win_order = {"5h": 0, "hourly": 0, "daily": 1, "weekly": 2}
    win_label = {"5h": "5小时窗口", "weekly": "7天周窗口", "daily": "日窗口"}
    group_alias = {
        "Gemini Models": "Gemini 模型池",
        "Claude and GPT models": "Claude / GPT 模型池",
    }

    groups: List[Dict[str, Any]] = []
    for g in raw_groups:
        if not isinstance(g, dict):
            continue
        raw_name = str(g.get("name") or "未分组")
        raw_buckets = g.get("buckets") if isinstance(g.get("buckets"), list) else []
        parsed_buckets: List[Dict[str, Any]] = []
        for b in raw_buckets:
            if not isinstance(b, dict):
                continue
            frac_raw = b.get("remaining_fraction")
            if frac_raw is None:
                continue
            remaining_pct = _clamp_pct(float(frac_raw) * 100.0)
            used_pct = _clamp_pct(100.0 - remaining_pct)
            win = str(b.get("window") or "").strip().lower()
            reset_at = str(b.get("reset_time") or "")
            reset_local, reset_in = format_reset_info(reset_at, now=now)
            if not reset_local and remaining_pct >= 99.9:
                reset_in = "满额"
            parsed_buckets.append(
                {
                    "id": str(b.get("id") or win or "bucket"),
                    "label": win_label.get(win) or str(b.get("name") or win or "额度"),
                    "window": win or "other",
                    "remaining_pct": remaining_pct,
                    "used_pct": used_pct,
                    "reset_at": reset_at,
                    "reset_at_local": reset_local,
                    "reset_in_text": reset_in,
                    "status": _severity_from_remaining(remaining_pct),
                }
            )
        parsed_buckets.sort(key=lambda x: (win_order.get(x["window"], 9), x["id"]))
        groups.append(
            {
                "name": group_alias.get(raw_name, raw_name),
                "raw_name": raw_name,
                "description": str(g.get("description") or ""),
                "buckets": parsed_buckets,
            }
        )

    return {
        "provider": "agy",
        "title": "Antigravity (AGY)",
        "plan": "",
        "ok": True,
        "error": "",
        "stale": False,
        "groups": groups,
    }


def fetch_agy_quota(
    cfg: QuotaConfig,
    *,
    now: Optional[datetime] = None,
) -> Dict[str, Any]:
    """调用官方原生非对话子命令 agy usage --json（0 AI 额度）。"""
    try:
        proc = subprocess.run(
            [cfg.agy_bin, "usage", "--json"],
            capture_output=True,
            text=True,
            timeout=max(5, int(cfg.timeout_sec)),
            check=False,
        )
    except FileNotFoundError as exc:
        raise RuntimeError(f"未找到 agy 命令（{cfg.agy_bin}）") from exc
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError(f"agy usage --json 执行超时（>{cfg.timeout_sec}s）") from exc
    except Exception as exc:
        raise RuntimeError(f"执行 agy usage --json 失败: {exc}") from exc

    stdout = (proc.stdout or "").strip()
    stderr = (proc.stderr or "").strip()
    if proc.returncode != 0:
        msg = stderr or stdout or f"退出码 {proc.returncode}"
        raise RuntimeError(f"agy usage 失败: {msg[:240]}")

    # 兼容首行可能存在非 JSON 日志，逐行回退解析
    payload: Optional[Dict[str, Any]] = None
    try:
        obj = json.loads(stdout)
        if isinstance(obj, dict):
            payload = obj
    except json.JSONDecodeError:
        for line in reversed(stdout.splitlines()):
            line = line.strip()
            if not line.startswith("{"):
                continue
            try:
                obj = json.loads(line)
                if isinstance(obj, dict):
                    payload = obj
                    break
            except json.JSONDecodeError:
                continue

    if payload is None:
        raise RuntimeError(f"agy usage --json 输出无法解析为 JSON: {stdout[:200]}")
    return parse_agy_quota_payload(payload, now=now)


def parse_codex_quota_payload(
    payload: Dict[str, Any], *, now: Optional[datetime] = None
) -> Dict[str, Any]:
    """兼容 account/rateLimits/read 单额度池与多额度池，重置时间为 Unix 秒。"""
    pools = dict(payload.get("rateLimitsByLimitId") or {})
    main = payload.get("rateLimits") or {}
    if main:
        pools.setdefault(main.get("limitId") or "codex", main)
    groups = []
    plan = ""
    for key, pool in pools.items():
        buckets = []
        for slot in ("primary", "secondary"):
            item = pool.get(slot) or {}
            if item.get("usedPercent") is None:
                continue
            used = _clamp_pct(item["usedPercent"])
            remaining = _clamp_pct(100 - used)
            mins = item.get("windowDurationMins")
            label = "主窗口" if slot == "primary" else "次窗口"
            if mins:
                label = (f"{mins // 1440}d" if mins % 1440 == 0 else
                         f"{mins // 60}h" if mins % 60 == 0 else f"{mins}m")
            reset = item.get("resetsAt")
            iso = datetime.fromtimestamp(reset, timezone.utc).isoformat() if reset else ""
            local, countdown = format_reset_info(iso, now=now)
            buckets.append({
                "id": slot, "label": label, "window": label,
                "used_pct": used, "remaining_pct": remaining,
                "reset_at": iso, "reset_at_local": local, "reset_in_text": countdown,
                "status": _severity_from_remaining(remaining),
            })
        if buckets:
            plan = plan or pool.get("planType") or ""
            groups.append({"name": pool.get("limitName") or ("订阅额度" if key == "codex" else key),
                           "description": "", "buckets": buckets})
    if not groups:
        raise RuntimeError("Codex 未返回可用的额度窗口，请检查 CLI 登录和套餐")
    return {"provider": "codex", "title": "Codex", "plan": plan, "groups": groups,
            "ok": True, "error": "", "stale": False}


def fetch_codex_quota(cfg: QuotaConfig) -> Dict[str, Any]:
    """通过 CLI 的 stdio 协议只读查额度，不创建会话，不读取登录文件。"""
    try:
        proc = subprocess.Popen(
            ["codex", "app-server", "--listen", "stdio://"],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            text=True, encoding="utf-8",
        )
    except FileNotFoundError as exc:
        raise RuntimeError("未找到 codex 命令") from exc

    def send(message: Dict[str, Any]) -> None:
        assert proc.stdin is not None
        proc.stdin.write(json.dumps(message) + "\n")
        proc.stdin.flush()

    def receive(request_id: int) -> Dict[str, Any]:
        assert proc.stdout is not None
        for line in proc.stdout:
            response = json.loads(line)
            if response.get("id") != request_id or "method" in response:
                continue
            if "error" in response:
                raise RuntimeError("Codex 额度查询失败，请检查 CLI 版本、网络和 ChatGPT 登录状态")
            return response["result"]
        raise RuntimeError("Codex 额度查询超时或进程提前退出")

    with proc:
        timer = threading.Timer(cfg.timeout_sec, proc.kill)
        timer.start()
        try:
            send({"id": 1, "method": "initialize", "params": {
                "clientInfo": {"name": "mt_pipeline", "version": "0.4.0"}}})
            receive(1)
            send({"method": "initialized"})
            send({"id": 2, "method": "account/rateLimits/read"})
            return parse_codex_quota_payload(receive(2))
        finally:
            timer.cancel()
            proc.terminate()
            try:
                proc.wait(timeout=1)
            except subprocess.TimeoutExpired:
                proc.kill()


class QuotaService:
    """线程安全的多套餐额度只读缓存服务（默认 10 分钟缓存，支持手动刷新与动态调整缓存周期）。"""

    def __init__(
        self,
        config: AppConfig,
        *,
        fetchers: Optional[Dict[str, Callable[[QuotaConfig], Dict[str, Any]]]] = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._config = config
        self._quota_cfg = config.quotas
        self._clock = clock
        self._lock = threading.Lock()
        self._cache_ttl_sec: int = max(0, int(self._quota_cfg.cache_ttl_sec))
        self._last_fetch_mono: float = 0.0
        self._last_fetched_at: str = ""
        self._provider_snapshots: Dict[str, Dict[str, Any]] = {}
        self._fetchers: Dict[str, Callable[[QuotaConfig], Dict[str, Any]]] = fetchers or {
            "claude": fetch_claude_quota,
            "agy": fetch_agy_quota,
            "codex": fetch_codex_quota,
        }

    @property
    def cache_ttl_sec(self) -> int:
        with self._lock:
            return self._cache_ttl_sec

    def update_cache_ttl(self, cache_ttl_sec: int) -> Dict[str, Any]:
        val = int(cache_ttl_sec)
        if val != 0 and (val < 60 or val > 86400):
            raise ValueError("cache_ttl_sec 须为 0（仅手动）或 60~86400 之间的秒数")
        with self._lock:
            self._cache_ttl_sec = val
            return {
                "enabled": self._quota_cfg.enabled,
                "cache_ttl_sec": self._cache_ttl_sec,
                "providers": list(self._quota_cfg.providers),
            }

    def get_quotas(self, *, refresh: bool = False) -> Dict[str, Any]:
        """获取额度快照；未过期且非强制刷新时直接命中缓存。"""
        if not self._quota_cfg.enabled:
            return {
                "enabled": False,
                "from_cache": True,
                "cache_ttl_sec": self.cache_ttl_sec,
                "fetched_at": "",
                "next_refresh_in_sec": None,
                "providers": [],
            }

        with self._lock:
            now_m = self._clock()
            ttl = self._cache_ttl_sec
            has_cache = self._last_fetch_mono > 0 and bool(self._provider_snapshots)
            age = (now_m - self._last_fetch_mono) if has_cache else float("inf")

            if has_cache and not refresh:
                # ttl == 0 表示仅手动刷新，有缓存就直接复用
                if ttl == 0 or age < ttl:
                    return self._build_response_locked(from_cache=True, now_m=now_m)

            # 手动刷新最小保护间隔，避免狂点把 Claude 刷出 429
            min_gap = max(0, int(self._quota_cfg.min_manual_interval_sec))
            if refresh and has_cache and min_gap > 0 and age < min_gap:
                resp = self._build_response_locked(from_cache=True, now_m=now_m)
                resp["throttled"] = True
                resp["throttle_wait_sec"] = max(1, int(min_gap - age))
                return resp

            providers_order = [
                p.strip().lower() for p in self._quota_cfg.providers if p.strip()
            ]
            if not providers_order:
                providers_order = ["claude", "agy", "codex"]

            results = self._fetch_all(providers_order)
            fetched_at_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            for pname in providers_order:
                ok_data, err_msg = results[pname]
                if ok_data is not None:
                    ok_data["fetched_at"] = fetched_at_str
                    ok_data["stale"] = False
                    ok_data["ok"] = True
                    ok_data["error"] = ""
                    self._provider_snapshots[pname] = ok_data
                else:
                    prev = self._provider_snapshots.get(pname)
                    if prev is not None and prev.get("groups"):
                        stale_copy = dict(prev)
                        stale_copy["stale"] = True
                        stale_copy["ok"] = False
                        stale_copy["error"] = err_msg
                        self._provider_snapshots[pname] = stale_copy
                    else:
                        title = {"claude": "Claude", "agy": "Antigravity (AGY)", "codex": "Codex"}.get(pname, pname)
                        self._provider_snapshots[pname] = {
                            "provider": pname,
                            "title": title,
                            "plan": "",
                            "ok": False,
                            "error": err_msg,
                            "stale": False,
                            "fetched_at": fetched_at_str,
                            "groups": [],
                        }

            self._last_fetch_mono = self._clock()
            self._last_fetched_at = fetched_at_str
            return self._build_response_locked(
                from_cache=False, now_m=self._last_fetch_mono
            )

    def _fetch_all(
        self, providers: List[str]
    ) -> Dict[str, Tuple[Optional[Dict[str, Any]], str]]:
        def _run_one(name: str) -> Tuple[str, Optional[Dict[str, Any]], str]:
            fn = self._fetchers.get(name)
            if fn is None:
                return name, None, f"不支持的套餐类型: {name}"
            try:
                return name, fn(self._quota_cfg), ""
            except Exception as exc:
                return name, None, str(exc)

        out: Dict[str, Tuple[Optional[Dict[str, Any]], str]] = {}
        if len(providers) <= 1:
            for p in providers:
                name, data, err = _run_one(p)
                out[name] = (data, err)
            return out

        with ThreadPoolExecutor(max_workers=len(providers)) as pool:
            for name, data, err in pool.map(_run_one, providers):
                out[name] = (data, err)
        return out

    def _build_response_locked(
        self, *, from_cache: bool, now_m: float
    ) -> Dict[str, Any]:
        ttl = self._cache_ttl_sec
        age_sec = int(max(0.0, now_m - self._last_fetch_mono)) if self._last_fetch_mono > 0 else 0
        next_in: Optional[int] = None
        if ttl > 0 and self._last_fetch_mono > 0:
            next_in = max(0, ttl - age_sec)
        providers_order = [
            p.strip().lower() for p in self._quota_cfg.providers if p.strip()
        ]
        ordered = [
            self._provider_snapshots[p]
            for p in (providers_order or self._provider_snapshots)
            if p in self._provider_snapshots
        ]
        return {
            "enabled": True,
            "from_cache": from_cache,
            "cache_ttl_sec": ttl,
            "cache_age_sec": age_sec,
            "fetched_at": self._last_fetched_at,
            "next_refresh_in_sec": next_in,
            "providers": ordered,
        }
