"""钉钉通知适配器：支持群自定义机器人 Webhook（左侧机器人回复）、dws-wrapper 群消息/文件与傻妞通知。"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import shutil
import socket
import ssl
import subprocess
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path
from typing import Any, Callable, Optional, Tuple

from mt_pipeline.config import AppConfig

BOT_MSG_PREFIX = "🤖 [mt]"


def _build_signed_webhook_url(webhook_url: str, secret: str = "") -> str:
    raw = (webhook_url or "").strip()
    if not raw:
        return ""
    if not raw.lower().startswith("http"):
        raw = f"https://oapi.dingtalk.com/robot/send?access_token={urllib.parse.quote(raw, safe='')}"
    sec = (secret or "").strip()
    if not sec:
        return raw
    ts = str(int(time.time() * 1000))
    string_to_sign = f"{ts}\n{sec}".encode("utf-8")
    digest = hmac.new(sec.encode("utf-8"), string_to_sign, digestmod=hashlib.sha256).digest()
    sign = urllib.parse.quote_plus(base64.b64encode(digest).decode("utf-8"))
    sep = "&" if "?" in raw else "?"
    return f"{raw}{sep}timestamp={ts}&sign={sign}"


def _extract_open_msg_id(obj: Any) -> str:
    if isinstance(obj, dict):
        for k in ("openMessageId", "messageId", "msgId"):
            if obj.get(k):
                return str(obj[k])
        for v in obj.values():
            found = _extract_open_msg_id(v)
            if found:
                return found
    elif isinstance(obj, list):
        for x in obj:
            found = _extract_open_msg_id(x)
            if found:
                return found
    return ""


class ShaniuNotifier:
    def __init__(self, config: AppConfig) -> None:
        self.config = config
        self._on_group_msg_sent: Optional[Callable[[str], None]] = None

    def set_group_msg_callback(self, cb: Optional[Callable[[str], None]]) -> None:
        self._on_group_msg_sent = cb

    def _send_via_webhook(
        self, title: str, body: str
    ) -> Tuple[bool, str]:
        """通过钉钉群自定义机器人 Webhook 发送 Markdown 消息（左侧机器人气泡，绝不自触发）。"""
        dc = self.config.dingtalk_control
        sent, reason = self.send_robot_markdown(dc.webhook_url, dc.webhook_secret, title, body)
        return bool(sent), reason

    @staticmethod
    def send_robot_markdown(webhook_url: str, secret: str, title: str, body: str) -> Tuple[Optional[bool], str]:
        """True 已受理，False 明确未发出或被拒绝，None 结果未知。仅返回脱敏原因。"""
        url = _build_signed_webhook_url(webhook_url, secret)
        if not url:
            return False, "未配置 webhook_url"
        payload = json.dumps(
            {
                "msgtype": "markdown",
                "markdown": {
                    "title": (title or "mt-pipeline 助手")[:60],
                    "text": body,
                },
            },
            ensure_ascii=False,
        ).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=payload,
            headers={"Content-Type": "application/json; charset=utf-8"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                raw = resp.read().decode("utf-8", errors="replace").strip()
            data = json.loads(raw) if raw else {}
            code = data.get("errcode") if isinstance(data, dict) else None
            if type(code) is not int:
                return None, "钉钉回执缺少有效错误码"
            if code == 0:
                return True, "群机器人消息已发送"
            return False, f"钉钉拒绝发送（errcode={code}）"
        except urllib.error.HTTPError as exc:
            # 拒绝请求的客户端错误和网关异常不同，后者可能已转交给钉钉。
            rejected = exc.code in (400, 401, 403, 404, 413, 429)
            return (False if rejected else None), f"钉钉接口 HTTP {exc.code}"
        except Exception as exc:
            cause = exc.reason if isinstance(exc, urllib.error.URLError) else exc
            unsent = isinstance(cause, (socket.gaierror, ConnectionRefusedError, ssl.SSLCertVerificationError))
            return (False if unsent else None), f"群机器人发送异常（{type(cause).__name__}）"

    def send_to_control_group(
        self,
        text: str,
        *,
        title: str = "mt-pipeline 通知",
        ref_msg_id: str = "",
        ref_sender: str = "",
    ) -> Tuple[bool, str, str]:
        """向专属钉钉控制群发送带固定前缀的机器人回执/通知，返回 (ok, msg, openMessageId)。"""
        dc = self.config.dingtalk_control
        if not dc.enabled or (not dc.group_id and not dc.webhook_url):
            return False, "dingtalk_control 未启用或未配置 group_id/webhook_url", ""

        body = text.strip()
        if not body.startswith(BOT_MSG_PREFIX):
            body = f"{BOT_MSG_PREFIX}\n{body}"

        # 优先走群自定义机器人 Webhook（左侧独立机器人身份，与本人气泡完全分离）
        if dc.webhook_url:
            ok_w, msg_w = self._send_via_webhook(title, body)
            if ok_w:
                return True, msg_w, ""
            if not dc.group_id:
                return False, msg_w, ""

        dws_bin = Path(self.config.paths.dws_wrapper_bin)
        cmd_bin = str(dws_bin) if dws_bin.exists() else "dws-wrapper"
        idem = f"mtctl-{uuid.uuid4().hex[:16]}"

        if ref_msg_id and ref_sender:
            args = [
                cmd_bin,
                "chat",
                "message",
                "reply",
                "--conversation-id",
                dc.group_id,
                "--ref-msg-id",
                ref_msg_id,
                "--ref-sender",
                ref_sender,
                "--uuid",
                idem,
                "--text",
                body,
            ]
        else:
            args = [
                cmd_bin,
                "chat",
                "message",
                "send",
                "--group",
                dc.group_id,
                "--title",
                title[:48],
                "--uuid",
                idem,
                "--text",
                body,
            ]

        try:
            proc = subprocess.run(
                args,
                capture_output=True,
                text=True,
                timeout=30,
            )
            raw = (proc.stdout or "").strip()
            if proc.returncode != 0 or not raw:
                err = (proc.stderr or raw or f"exit={proc.returncode}").strip()
                return False, f"控制群发送失败: {err[:240]}", ""
            outer = json.loads(raw)
            if outer.get("status") != "ok" or outer.get("exitCode") not in (0, None):
                err = str(outer.get("stderr") or outer.get("error") or raw)[:240]
                return False, f"控制群发送失败: {err}", ""
            mid = _extract_open_msg_id(outer.get("stdout") or outer)
            if mid and self._on_group_msg_sent:
                try:
                    self._on_group_msg_sent(mid)
                except Exception:
                    pass
            return True, "控制群消息已发送", mid
        except Exception as exc:
            return False, f"控制群发送异常: {exc}", ""

    def send_file_to_control_group(
        self,
        file_path: Path,
        *,
        display_name: str = "",
    ) -> Tuple[bool, str, str]:
        """将本地文档（如 plan.md / code-review.md）以群文件消息发送到专属控制群，便于直接全文阅读。"""
        dc = self.config.dingtalk_control
        if not dc.enabled or not dc.group_id:
            return False, "dingtalk_control 未启用或未配置 group_id", ""
        src = Path(file_path)
        if not src.is_file() or src.stat().st_size == 0:
            return False, f"文档不存在或为空: {src.name}", ""

        dws_bin = Path(self.config.paths.dws_wrapper_bin)
        cmd_bin = str(dws_bin) if dws_bin.exists() else "dws-wrapper"
        idem = f"mtfile-{uuid.uuid4().hex[:16]}"
        safe_name = Path(display_name or src.name).name

        try:
            with tempfile.TemporaryDirectory(prefix="mt-doc-") as tmpdir:
                staged = Path(tmpdir) / safe_name
                shutil.copy2(src, staged)
                proc = subprocess.run(
                    [
                        cmd_bin,
                        "chat",
                        "message",
                        "send",
                        "--group",
                        dc.group_id,
                        "--msg-type",
                        "file",
                        "--file-path",
                        str(staged),
                        "--uuid",
                        idem,
                    ],
                    capture_output=True,
                    text=True,
                    timeout=45,
                )
            raw = (proc.stdout or "").strip()
            if proc.returncode != 0 or not raw:
                err = (proc.stderr or raw or f"exit={proc.returncode}").strip()
                return False, f"发送文档失败: {err[:240]}", ""
            outer = json.loads(raw)
            if outer.get("status") != "ok" or outer.get("exitCode") not in (0, None):
                err = str(outer.get("stderr") or outer.get("error") or raw)[:240]
                return False, f"发送文档失败: {err}", ""
            mid = _extract_open_msg_id(outer.get("stdout") or outer)
            if mid and self._on_group_msg_sent:
                try:
                    self._on_group_msg_sent(mid)
                except Exception:
                    pass
            return True, f"已发送文档 {safe_name}", mid
        except Exception as exc:
            return False, f"发送文档异常: {exc}", ""

    def send(self, text: str) -> Tuple[bool, str]:
        results = []
        any_ok = False

        # 1. 专属钉钉控制群镜像投递（不看 HTML 直接在群里引用决策）
        dc = self.config.dingtalk_control
        if dc.enabled and (dc.group_id or dc.webhook_url) and dc.mirror_notifications:
            first_line = (text.strip().splitlines() or ["mt-pipeline 通知"])[0]
            ok_g, msg_g, _ = self.send_to_control_group(text, title=first_line[:48])
            any_ok = any_ok or ok_g
            results.append(msg_g)

        # 2. 原有傻妞通知通道
        if self.config.notifications.enabled:
            bin_path = Path(self.config.paths.shaniu_send_bin)
            cfg_path = Path(self.config.paths.shaniu_config)
            if bin_path.exists() and cfg_path.exists():
                try:
                    proc = subprocess.run(
                        [str(bin_path), "--config", str(cfg_path)],
                        input=text,
                        capture_output=True,
                        text=True,
                        timeout=20,
                    )
                    if proc.returncode == 0:
                        any_ok = True
                        results.append("傻妞通知已发送")
                    else:
                        msg = (proc.stderr or proc.stdout or f"exit={proc.returncode}").strip()
                        results.append(f"傻妞发送失败: {msg[:240]}")
                except Exception as exc:
                    results.append(f"傻妞发送异常: {exc}")
            elif not results:
                return False, f"未找到 shaniu-send 或配置: {bin_path}"
        elif not results:
            return False, "notifications.enabled=false，已跳过发送"

        return any_ok, "；".join(results)
