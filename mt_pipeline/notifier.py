"""傻妞钉钉通知适配器：复用 ~/.local/bin/shaniu-send，失败不阻塞流水线。"""

from __future__ import annotations

import subprocess
from pathlib import Path
from typing import Tuple

from mt_pipeline.config import AppConfig


class ShaniuNotifier:
    def __init__(self, config: AppConfig) -> None:
        self.config = config

    def send(self, text: str) -> Tuple[bool, str]:
        if not self.config.notifications.enabled:
            return False, "notifications.enabled=false，已跳过发送"

        bin_path = Path(self.config.paths.shaniu_send_bin)
        cfg_path = Path(self.config.paths.shaniu_config)
        if not bin_path.exists():
            return False, f"未找到 shaniu-send: {bin_path}"
        if not cfg_path.exists():
            return False, f"未找到傻妞配置文件: {cfg_path}"

        try:
            proc = subprocess.run(
                [str(bin_path), "--config", str(cfg_path)],
                input=text,
                capture_output=True,
                text=True,
                timeout=20,
            )
            if proc.returncode == 0:
                return True, "傻妞通知已发送"
            msg = (proc.stderr or proc.stdout or f"exit={proc.returncode}").strip()
            return False, f"傻妞发送失败: {msg[:300]}"
        except Exception as exc:
            return False, f"傻妞发送异常: {exc}"
