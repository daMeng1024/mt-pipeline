"""定时任务工作台：管理当前用户 crontab（`crontab -l`）。

设计要点：
1. 只管当前用户 crontab，不碰 /etc/cron.d、systemd timer。
2. 解析 → 渲染逐行保留原文（环境变量、注释、解析不了的行原样 round-trip），只改目标行。
3. 所有写入都走「预览 diff → 用户确认 → 备份当前 crontab → crontab <新文件>」，并用 base_hash 防并发覆盖。
4. AI 自然语言建议只读：把当前 crontab + 用户一句话交给引擎，解析回完整新 crontab，再走同一套 diff 确认。
   日常查看 0 AI 额度，只有用户主动提问时才调用。
5. crontab 读写、AI 调用、时钟都可注入，测试不碰真实 crontab / AI CLI。
"""

from __future__ import annotations

import difflib
import hashlib
import os
import re
import subprocess
import tempfile
import threading
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

from croniter import croniter
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from .config import AppConfig, StageEngineConfig
from .engines import _extract_engine_text, build_engine_command

PROJECT_ROOT = Path(__file__).resolve().parent.parent

ENV_RE = re.compile(r"^\s*([A-Za-z_][A-Za-z0-9_]*)\s*=(.*)$")
SPECIAL_RE = re.compile(
    r"^(@(?:reboot|yearly|annually|monthly|weekly|daily|midnight|hourly))\s+(\S.*)$"
)
FIELDS_RE = re.compile(r"^(\S+)\s+(\S+)\s+(\S+)\s+(\S+)\s+(\S+)\s+(\S.*)$")
FIELD_TOKEN_RE = re.compile(r"^[0-9A-Za-z*/,\-]+$")
PAUSE_PREFIX_RE = re.compile(r"^\s*#\s*")
# 重定向目标：`>> file`、`> file`、`2>> file`；`2>&1` 因目标以 & 开头不会命中
REDIRECT_RE = re.compile(r"(?:^|[\s;])\d?>>?\s*([^\s;&|<>]+)")
CRONTAB_BLOCK_RE = re.compile(r"```crontab[ \t]*\r?\n([\s\S]*?)```", re.IGNORECASE)

LOG_TAIL_READ_BYTES = 64 * 1024
MAX_LINE_CHARS = 500


class CronAdminError(RuntimeError):
    """crontab 读写或执行失败（映射为 HTTP 502）。"""


class CronConflictError(RuntimeError):
    """页面看到的 crontab 已被别处修改（映射为 HTTP 409）。"""


# ---------------------------------------------------------------------------
# 解析
# ---------------------------------------------------------------------------


@dataclass
class CronLine:
    idx: int
    raw: str
    kind: str  # blank | env | comment | job | unknown
    paused: bool = False
    schedule: str = ""
    command: str = ""


def split_job_text(text: str) -> Optional[Tuple[str, str]]:
    """把一行（不含行首 #）拆成 (调度表达式, 命令)，不是合法 cron 任务时返回 None。"""
    s = (text or "").strip()
    if not s or s.startswith("#"):
        return None
    m = SPECIAL_RE.match(s)
    if m:
        return m.group(1), m.group(2).strip()
    m = FIELDS_RE.match(s)
    if not m:
        return None
    fields = m.groups()[:5]
    if not all(FIELD_TOKEN_RE.match(f) for f in fields):
        return None
    sched = " ".join(fields)
    try:
        if not croniter.is_valid(sched):
            return None
    except Exception:
        return None
    return sched, m.group(6).strip()


def classify_line(idx: int, raw: str) -> CronLine:
    s = raw.strip()
    if not s:
        return CronLine(idx, raw, "blank")
    if s.startswith("#"):
        body = PAUSE_PREFIX_RE.sub("", s, count=1)
        parsed = split_job_text(body)
        if parsed:
            return CronLine(idx, raw, "job", paused=True, schedule=parsed[0], command=parsed[1])
        return CronLine(idx, raw, "comment")
    if ENV_RE.match(s):  # cron 行首必是数字/*/@，不会与 NAME= 冲突
        return CronLine(idx, raw, "env")
    parsed = split_job_text(s)
    if parsed:
        return CronLine(idx, raw, "job", schedule=parsed[0], command=parsed[1])
    return CronLine(idx, raw, "unknown")


def parse_crontab(text: str) -> List[CronLine]:
    """逐行分类；`render_lines` 用 raw 拼回可与原文逐字节一致。"""
    return [classify_line(i, raw) for i, raw in enumerate((text or "").split("\n"))]


def render_lines(raws: List[str]) -> str:
    return "\n".join(raws)


def text_hash(text: str) -> str:
    return hashlib.sha256((text or "").encode("utf-8")).hexdigest()[:16]


def parse_env(lines: List[CronLine]) -> Dict[str, str]:
    env: Dict[str, str] = {}
    for ln in lines:
        if ln.kind != "env":
            continue
        m = ENV_RE.match(ln.raw.strip())
        if not m:
            continue
        val = m.group(2).strip()
        if len(val) >= 2 and val[0] == val[-1] and val[0] in ("'", '"'):
            val = val[1:-1]
        env[m.group(1)] = val
    return env


def comment_block_start(lines: List[CronLine], idx: int) -> int:
    """任务行紧邻上方连续注释块的起始下标（无注释块时返回 idx 本身）。"""
    start = idx
    while start - 1 >= 0 and lines[start - 1].kind == "comment":
        start -= 1
    return start


def _strip_comment(raw: str) -> str:
    return PAUSE_PREFIX_RE.sub("", raw.strip(), count=1).strip()


def guess_name(command: str) -> str:
    """无注释时从命令里猜个名字：取第一个像脚本/程序路径的 token 的文件名。"""
    skip = {"timeout", "flock", "python", "python3", "bash", "sh", "nice", "ionice", "env"}
    for tok in re.split(r"\s+", command or ""):
        if not tok or tok.startswith("-") or tok[0].isdigit() or tok.startswith(">"):
            continue
        base = tok.rstrip(";").split("/")[-1]
        if not base or base in skip or base.startswith("python"):
            continue
        if "/" in tok or base.endswith((".sh", ".py")):
            return base
    return (command or "").split(" ", 1)[0][:60]


def expand_home(path: str, home: str) -> str:
    p = path.replace("${HOME}", home).replace("$HOME", home)
    if p.startswith("~/") or p == "~":
        p = home + p[1:]
    return p


def extract_log_paths(command: str, home: str) -> List[str]:
    out: List[str] = []
    for m in REDIRECT_RE.finditer(command or ""):
        target = m.group(1).strip("'\"")
        if not target or target == "/dev/null" or target.startswith("&"):
            continue
        target = expand_home(target, home)
        if target not in out:
            out.append(target)
    return out


def read_log_tail(path: Path, lines: int) -> List[str]:
    try:
        size = path.stat().st_size
        with path.open("rb") as f:
            if size > LOG_TAIL_READ_BYTES:
                f.seek(size - LOG_TAIL_READ_BYTES)
            data = f.read()
    except OSError:
        return []
    text = data.decode("utf-8", errors="replace")
    rows = text.splitlines()
    if size > LOG_TAIL_READ_BYTES and rows:
        rows = rows[1:]  # 首行可能被截断
    return [r[:MAX_LINE_CHARS] for r in rows[-max(1, lines):]]


# ---------------------------------------------------------------------------
# 调度翻译
# ---------------------------------------------------------------------------

_SPECIAL_TEXT = {
    "@reboot": "开机时运行一次",
    "@yearly": "每年 1 月 1 日 00:00",
    "@annually": "每年 1 月 1 日 00:00",
    "@monthly": "每月 1 日 00:00",
    "@weekly": "每周日 00:00",
    "@daily": "每天 00:00",
    "@midnight": "每天 00:00",
    "@hourly": "每小时整点",
}
_DOW = {
    "0": "周日", "1": "周一", "2": "周二", "3": "周三", "4": "周四", "5": "周五", "6": "周六", "7": "周日",
    "sun": "周日", "mon": "周一", "tue": "周二", "wed": "周三", "thu": "周四", "fri": "周五", "sat": "周六",
}


def _num_list(f: str) -> Optional[List[str]]:
    return f.split(",") if re.fullmatch(r"\d+(,\d+)*", f) else None


def _dow_text(dow: str) -> Optional[str]:
    parts = []
    for seg in dow.lower().split(","):
        if "-" in seg:
            a, _, b = seg.partition("-")
            if a not in _DOW or b not in _DOW:
                return None
            parts.append(f"{_DOW[a]}至{_DOW[b]}")
        elif seg in _DOW:
            parts.append(_DOW[seg])
        else:
            return None
    return "每" + "、".join(parts)


def humanize_schedule(expr: str) -> str:
    """把常见 cron 表达式翻成大白话；复杂的原样返回并标注「自定义」。"""
    expr = (expr or "").strip()
    if expr.startswith("@"):
        return _SPECIAL_TEXT.get(expr, expr)
    parts = expr.split()
    if len(parts) != 5:
        return expr
    mi, hr, dom, mon, dow = parts
    custom = f"自定义：{expr}"
    mins, hrs = _num_list(mi), _num_list(hr)

    clock = False
    if mins and hrs and len(mins) * len(hrs) <= 6:
        time_desc = "、".join(f"{int(h):02d}:{int(m):02d}" for h in hrs for m in mins)
        clock = True
    elif mi.startswith("*/") and hr == "*":
        time_desc = f"每 {mi[2:]} 分钟"
    elif mi == "*" and hr == "*":
        time_desc = "每分钟"
    elif mins and hr == "*":
        time_desc = "每小时第 " + "、".join(mins) + " 分"
    elif mins and hr.startswith("*/"):
        time_desc = f"每 {hr[2:]} 小时（第 {'、'.join(mins)} 分）"
    elif mins and re.fullmatch(r"\d+-\d+", hr):
        a, b = hr.split("-")
        time_desc = f"{int(a)} 点至 {int(b)} 点每小时第 {'、'.join(mins)} 分"
    else:
        return custom

    if dom != "*" and dow != "*":
        return custom  # 日与周同时限定是“或”语义，不硬翻
    if mon != "*":
        months = _num_list(mon)
        if not months:
            return custom
        mon_desc = "每年 " + "、".join(months) + " 月"
    else:
        mon_desc = ""

    if dom != "*":
        days = _num_list(dom)
        if days:
            day_desc = ("" if mon_desc else "每月 ") + "、".join(days) + " 日"
        elif dom.startswith("*/") and not mon_desc:
            day_desc = f"每 {dom[2:]} 天"
        else:
            return custom
    elif dow != "*":
        day_desc = _dow_text(dow) or ""
        if not day_desc:
            return custom
    else:
        day_desc = "" if (mon_desc or not clock) else "每天"

    head = " ".join(x for x in (mon_desc, day_desc) if x)
    return f"{head} {time_desc}".strip()


def next_run(expr: str, now: datetime) -> Optional[datetime]:
    if not expr or expr == "@reboot":
        return None
    try:
        return croniter(expr, now).get_next(datetime)
    except Exception:
        return None


def side_effect_hints(title: str, notes: List[str], command: str) -> List[str]:
    """立即执行前的副作用提醒（关键字粗判，只做提示）。"""
    blob = " ".join([title, *notes, command]).lower()
    hints = []
    if any(k in blob for k in ("推", "通知", "傻妞", "钉钉", "notify", "shaniu", "pushplus")):
        hints.append("可能会推送钉钉/傻妞/微信消息")
    if any(k in blob for k in ("弹窗", "浏览器", "browser", "lianjia")):
        hints.append("可能会弹出浏览器窗口")
    if any(k in blob for k in ("backup", "备份")):
        hints.append("会执行一次备份")
    return hints


# ---------------------------------------------------------------------------
# 改动操作（纯函数：旧文本 + 操作 → 新文本）
# ---------------------------------------------------------------------------


class CronOp(BaseModel):
    op: str  # pause | resume | delete | update | add
    line: Optional[int] = None  # 目标任务行下标（0 起）
    schedule: str = ""
    command: str = ""
    title: Optional[str] = None  # update/add：用途注释；None=不改


def _validated_job(schedule: str, command: str) -> str:
    schedule = (schedule or "").strip()
    command = (command or "").strip()
    if "\n" in command or "\r" in command:
        raise ValueError("命令必须是单行")
    if not schedule or not command:
        raise ValueError("调度和命令都不能为空")
    line = f"{schedule} {command}"
    if not split_job_text(line):
        raise ValueError(f"调度表达式不合法：{schedule}")
    return line


def _clean_title(title: str) -> str:
    t = (title or "").replace("\r", " ").replace("\n", " ").strip()
    return PAUSE_PREFIX_RE.sub("", t, count=1).strip() if t.startswith("#") else t


def apply_op(text: str, op: CronOp) -> str:
    lines = parse_crontab(text)
    raws = [ln.raw for ln in lines]
    kind = (op.op or "").strip().lower()

    if kind == "add":
        new_line = _validated_job(op.schedule, op.command)
        insert_at = len(raws)
        while insert_at > 0 and raws[insert_at - 1].strip() == "":
            insert_at -= 1
        block: List[str] = []
        title = _clean_title(op.title or "")
        if title:
            block.append(f"# {title}")
        block.append(new_line)
        raws[insert_at:insert_at] = block
        if not raws or raws[-1] != "":
            raws.append("")  # crontab 要求末尾换行
        return render_lines(raws)

    if op.line is None or not (0 <= op.line < len(lines)) or lines[op.line].kind != "job":
        raise ValueError(f"第 {0 if op.line is None else op.line + 1} 行不是定时任务，请刷新后重试")
    i = op.line
    ln = lines[i]

    if kind == "pause":
        if ln.paused:
            raise ValueError("该任务已经是暂停状态")
        raws[i] = "# " + ln.raw
    elif kind == "resume":
        if not ln.paused:
            raise ValueError("该任务没有暂停")
        raws[i] = PAUSE_PREFIX_RE.sub("", ln.raw, count=1)
    elif kind == "delete":
        start = comment_block_start(lines, i)
        del raws[start : i + 1]
    elif kind == "update":
        new_line = _validated_job(op.schedule or ln.schedule, op.command or ln.command)
        raws[i] = ("# " + new_line) if ln.paused else new_line
        if op.title is not None:
            title = _clean_title(op.title)
            start = comment_block_start(lines, i)
            if title and start < i:
                raws[start] = f"# {title}"
            elif title:
                raws.insert(i, f"# {title}")
    else:
        raise ValueError(f"不支持的操作：{op.op}")
    return render_lines(raws)


def validate_new_text(new_text: str, base_text: str) -> List[str]:
    """新出现的无法识别行视为错误（原有的无法识别行允许原样保留）。"""
    base_unknown = {ln.raw for ln in parse_crontab(base_text) if ln.kind == "unknown"}
    errors = []
    for ln in parse_crontab(new_text):
        if ln.kind == "unknown" and ln.raw not in base_unknown:
            errors.append(f"第 {ln.idx + 1} 行无法识别为任务/环境变量/注释：{ln.raw[:120]}")
    return errors


def make_diff(old: str, new: str) -> str:
    return "".join(
        difflib.unified_diff(
            old.splitlines(keepends=True),
            new.splitlines(keepends=True),
            fromfile="当前 crontab",
            tofile="修改后",
            n=2,
        )
    )


def change_warnings(old: str, new: str) -> List[str]:
    old_lines, new_lines = parse_crontab(old), parse_crontab(new)
    warns = []
    if parse_env(old_lines) != parse_env(new_lines):
        warns.append("环境变量行有变化（SHELL/PATH/HOME/TZ 等），会影响所有任务")
    old_c = sum(1 for ln in old_lines if ln.kind == "comment")
    new_c = sum(1 for ln in new_lines if ln.kind == "comment")
    if new_c < old_c:
        warns.append(f"删掉了 {old_c - new_c} 行注释")
    old_jobs = sum(1 for ln in old_lines if ln.kind == "job")
    new_jobs = sum(1 for ln in new_lines if ln.kind == "job")
    if new_jobs < old_jobs:
        warns.append(f"任务数从 {old_jobs} 条减少到 {new_jobs} 条")
    return warns


def normalize_text(text: str) -> str:
    t = (text or "").replace("\r\n", "\n")
    return t if t.endswith("\n") or t == "" else t + "\n"


# ---------------------------------------------------------------------------
# crontab 读写后端（可注入）
# ---------------------------------------------------------------------------


class CrontabBackend:
    """真实后端：`crontab -l` / `crontab <file>`。"""

    def read(self) -> str:
        try:
            r = subprocess.run(["crontab", "-l"], capture_output=True, text=True, timeout=10)
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise CronAdminError(f"读取 crontab 失败: {exc}") from exc
        if r.returncode != 0:
            if "no crontab" in (r.stderr or "").lower():
                return ""
            raise CronAdminError(f"读取 crontab 失败: {(r.stderr or '').strip()}")
        return r.stdout

    def write(self, text: str) -> None:
        fd, path = tempfile.mkstemp(prefix="mt-crontab-", suffix=".txt")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                f.write(text)
            r = subprocess.run(["crontab", path], capture_output=True, text=True, timeout=10)
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise CronAdminError(f"写入 crontab 失败: {exc}") from exc
        finally:
            try:
                os.unlink(path)
            except OSError:
                pass
        if r.returncode != 0:
            raise CronAdminError(f"crontab 拒绝安装: {(r.stderr or r.stdout or '').strip()}")


AiRunner = Callable[[StageEngineConfig, str, Path], str]


def default_ai_runner(engine_cfg: StageEngineConfig, prompt: str, cwd: Path) -> str:
    eng = (engine_cfg.engine or "claude").strip().lower()
    if eng == "mock":
        m = re.search(r"```crontab\n([\s\S]*?)```", prompt)
        return "mock 引擎：未做修改。\n\n```crontab\n" + (m.group(1) if m else "") + "```\n"
    cmd_info = build_engine_command(engine_cfg, prompt=prompt, cwd=cwd, add_dirs=[])
    try:
        r = subprocess.run(
            cmd_info.cmd,
            cwd=str(cwd),
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=max(30, int(engine_cfg.timeout_sec or 240)),
        )
    except FileNotFoundError as exc:
        raise CronAdminError(f"未找到引擎可执行文件: {cmd_info.cmd[0]}") from exc
    except subprocess.TimeoutExpired as exc:
        raise CronAdminError(f"AI 超时（{engine_cfg.timeout_sec}s）") from exc
    text = _extract_engine_text(cmd_info.engine, r.stdout)
    if not CRONTAB_BLOCK_RE.search(text or "") and CRONTAB_BLOCK_RE.search(r.stdout or ""):
        text = r.stdout
    if r.returncode != 0 and not CRONTAB_BLOCK_RE.search(text or ""):
        tail = (r.stderr or text or "").strip()[-400:]
        raise CronAdminError(f"AI 引擎退出码 {r.returncode}: {tail}")
    return text


def build_ai_prompt(current: str, request: str) -> str:
    return (
        "你是 Linux crontab 助手。下面是当前用户的完整 crontab 原文：\n\n"
        "```crontab\n" + current + "```\n\n"
        "用户需求：" + request.strip() + "\n\n"
        "规则：\n"
        "1. 只做用户要求的改动；其他行（环境变量、注释、已暂停任务、空行）逐字保留、顺序不变。\n"
        "2. 暂停任务 = 在行首加 \"# \"；恢复 = 去掉行首注释符。新增任务要在上方加一行中文 # 注释说明用途。\n"
        "3. 不要执行命令、不要修改任何文件，只输出文本。可以只读查看脚本内容帮助理解。\n"
        "4. 如果用户只是提问或需求不明确/不应修改，直接回答或说明原因，并原样输出当前 crontab。\n"
        "输出格式：先用 3～8 行中文说明改了什么、为什么、有什么副作用要注意；"
        "最后输出一个 ```crontab 代码块，内容是修改后的完整 crontab。\n"
    )


# ---------------------------------------------------------------------------
# 服务
# ---------------------------------------------------------------------------


@dataclass
class _RunRecord:
    line_raw: str
    command: str
    pid: int
    started_at: str
    run_log: str
    proc: Any = field(repr=False, default=None)

    def status(self) -> Dict[str, Any]:
        rc = self.proc.poll() if self.proc is not None else None
        return {
            "pid": self.pid,
            "started_at": self.started_at,
            "run_log": Path(self.run_log).name,
            "running": self.proc is not None and rc is None,
            "exit_code": rc,
        }


class CronAdmin:
    def __init__(
        self,
        *,
        backend: Optional[CrontabBackend] = None,
        backup_dir: Path,
        run_log_dir: Path,
        ai_engine: Optional[StageEngineConfig] = None,
        ai_runner: Optional[AiRunner] = None,
        clock: Optional[Callable[[], datetime]] = None,
        log_tail_lines: int = 3,
        spawn: Optional[Callable[..., Any]] = None,
    ) -> None:
        self.backend = backend or CrontabBackend()
        self.backup_dir = Path(backup_dir)
        self.run_log_dir = Path(run_log_dir)
        self.ai_engine = ai_engine or StageEngineConfig(
            engine="claude", model="sonnet", effort="low", timeout_sec=240,
            readonly=True, allowed_tools="Read,Grep,Glob",
        )
        self.ai_runner = ai_runner or default_ai_runner
        self.clock = clock or (lambda: datetime.now().astimezone())
        self.log_tail_lines = max(1, int(log_tail_lines))
        self.spawn = spawn or subprocess.Popen
        self._lock = threading.Lock()
        self._runs: List[_RunRecord] = []

    @classmethod
    def from_config(cls, cfg: AppConfig) -> "CronAdmin":
        c = cfg.cron_admin

        def _abs(p: str) -> Path:
            path = Path(os.path.expanduser(p))
            return path if path.is_absolute() else PROJECT_ROOT / path

        return cls(
            backup_dir=_abs(c.backup_dir),
            run_log_dir=_abs(c.run_log_dir),
            ai_engine=c.ai,
            log_tail_lines=c.log_tail_lines,
        )

    # ---- 读 ----
    def _read_checked(self, base_hash: Optional[str]) -> str:
        current = self.backend.read()
        if base_hash is not None and text_hash(current) != base_hash:
            raise CronConflictError("crontab 已被其他地方修改，请刷新后重试")
        return current

    def _home(self, env: Dict[str, str]) -> str:
        return env.get("HOME") or os.path.expanduser("~")

    def describe_jobs(self, text: str) -> List[Dict[str, Any]]:
        lines = parse_crontab(text)
        env = parse_env(lines)
        home = self._home(env)
        now = self.clock()
        jobs = []
        for ln in lines:
            if ln.kind != "job":
                continue
            start = comment_block_start(lines, ln.idx)
            comments = [_strip_comment(lines[k].raw) for k in range(start, ln.idx)]
            title = comments[0] if comments else guess_name(ln.command)
            notes = comments[1:]
            nr = None if ln.paused else next_run(ln.schedule, now)
            logs = []
            for p in extract_log_paths(ln.command, home):
                path = Path(p)
                info: Dict[str, Any] = {"path": p, "exists": path.is_file()}
                if info["exists"]:
                    st = path.stat()
                    info.update(
                        mtime=datetime.fromtimestamp(st.st_mtime).strftime("%Y-%m-%d %H:%M:%S"),
                        mtime_ts=st.st_mtime,
                        size=st.st_size,
                        tail=read_log_tail(path, self.log_tail_lines),
                    )
                logs.append(info)
            runs = [r.status() for r in self._runs if r.command == ln.command]
            jobs.append(
                {
                    "line": ln.idx,
                    "raw": ln.raw,
                    "paused": ln.paused,
                    "schedule": ln.schedule,
                    "schedule_text": humanize_schedule(ln.schedule),
                    "next_run": nr.strftime("%Y-%m-%d %H:%M") if nr else None,
                    "next_run_ts": nr.timestamp() if nr else None,
                    "command": ln.command,
                    "title": title,
                    "has_comment": bool(comments),
                    "notes": notes,
                    "logs": logs,
                    "side_effects": side_effect_hints(title, notes, ln.command),
                    "last_manual_run": runs[-1] if runs else None,
                }
            )
        return jobs

    def snapshot(self) -> Dict[str, Any]:
        text = self.backend.read()
        lines = parse_crontab(text)
        return {
            "hash": text_hash(text),
            "text": text,
            "env": [ln.raw for ln in lines if ln.kind == "env"],
            "unknown_lines": [{"line": ln.idx, "raw": ln.raw} for ln in lines if ln.kind == "unknown"],
            "jobs": self.describe_jobs(text),
            "now": self.clock().strftime("%Y-%m-%d %H:%M:%S"),
            "backup_dir": str(self.backup_dir),
            "ai": {
                "engine": self.ai_engine.engine,
                "model": self.ai_engine.model,
                "effort": self.ai_engine.effort,
            },
        }

    # ---- 预览 / 写入 ----
    def _preview_payload(self, current: str, new_text: str) -> Dict[str, Any]:
        new_text = normalize_text(new_text)
        return {
            "base_hash": text_hash(current),
            "new_text": new_text,
            "diff": make_diff(current, new_text),
            "changed": new_text != current,
            "errors": validate_new_text(new_text, current),
            "warnings": change_warnings(current, new_text),
        }

    def preview(self, base_hash: str, op: Optional[CronOp] = None, new_text: Optional[str] = None) -> Dict[str, Any]:
        current = self._read_checked(base_hash)
        if op is not None:
            new_text = apply_op(current, op)
        if new_text is None:
            raise ValueError("缺少操作或新内容")
        return self._preview_payload(current, new_text)

    def _backup(self, text: str) -> Path:
        self.backup_dir.mkdir(parents=True, exist_ok=True)
        stamp = self.clock().strftime("%Y%m%d-%H%M%S")
        path = self.backup_dir / f"{stamp}.txt"
        n = 1
        while path.exists():
            path = self.backup_dir / f"{stamp}-{n}.txt"
            n += 1
        path.write_text(text, encoding="utf-8")
        return path

    def apply(self, base_hash: str, new_text: str) -> Dict[str, Any]:
        with self._lock:
            current = self._read_checked(base_hash)
            new_text = normalize_text(new_text)
            errors = validate_new_text(new_text, current)
            if errors:
                raise ValueError("；".join(errors))
            if new_text == current:
                raise ValueError("内容没有变化，无需写入")
            backup = self._backup(current)
            self.backend.write(new_text)
            after = self.backend.read()
            if after != new_text:
                raise CronAdminError(f"写入后回读与预期不一致，原内容已备份到 {backup}")
        snap = self.snapshot()
        snap["backup"] = str(backup)
        return snap

    # ---- 日志 ----
    def _job_at(self, text: str, line: int) -> CronLine:
        lines = parse_crontab(text)
        if not (0 <= line < len(lines)) or lines[line].kind != "job":
            raise ValueError(f"第 {line + 1} 行不是定时任务，请刷新后重试")
        return lines[line]

    def log_tail(self, base_hash: str, line: int, lines: int = 200) -> Dict[str, Any]:
        current = self._read_checked(base_hash)
        job = self._job_at(current, line)
        home = self._home(parse_env(parse_crontab(current)))
        n = max(10, min(int(lines or 200), 2000))
        out = []
        for p in extract_log_paths(job.command, home):
            path = Path(p)
            item: Dict[str, Any] = {"path": p, "exists": path.is_file(), "lines": []}
            if item["exists"]:
                item["mtime"] = datetime.fromtimestamp(path.stat().st_mtime).strftime("%Y-%m-%d %H:%M:%S")
                item["lines"] = read_log_tail(path, n)
            out.append(item)
        runs = [r for r in self._runs if r.command == job.command]
        manual = None
        if runs:
            rec = runs[-1]
            manual = {**rec.status(), "lines": read_log_tail(Path(rec.run_log), n)}
        return {"line": line, "command": job.command, "logs": out, "manual_run": manual}

    # ---- 立即执行 ----
    def run_now(self, base_hash: str, line: int) -> Dict[str, Any]:
        current = self._read_checked(base_hash)
        job = self._job_at(current, line)
        env_lines = parse_env(parse_crontab(current))
        home = self._home(env_lines)
        env = {
            "HOME": home,
            "USER": os.environ.get("USER", ""),
            "LOGNAME": os.environ.get("LOGNAME", os.environ.get("USER", "")),
            "SHELL": "/bin/sh",
            "PATH": "/usr/bin:/bin",
            "LANG": os.environ.get("LANG", "C.UTF-8"),
        }
        for k in ("DISPLAY", "WAYLAND_DISPLAY", "XDG_RUNTIME_DIR", "DBUS_SESSION_BUS_ADDRESS"):
            if os.environ.get(k):
                env[k] = os.environ[k]
        env.update(env_lines)
        shell = env.get("SHELL") or "/bin/sh"

        self.run_log_dir.mkdir(parents=True, exist_ok=True)
        stamp = self.clock().strftime("%Y%m%d-%H%M%S")
        run_log = self.run_log_dir / f"{stamp}-L{line + 1}.log"
        with run_log.open("w", encoding="utf-8") as lf:
            lf.write(f"[{stamp}] mt 手动立即执行（第 {line + 1} 行）\n$ {job.command}\n----\n")
        lf = run_log.open("a", encoding="utf-8")
        try:
            proc = self.spawn(
                [shell, "-c", job.command],
                cwd=home if os.path.isdir(home) else None,
                env=env,
                stdin=subprocess.DEVNULL,
                stdout=lf,
                stderr=subprocess.STDOUT,
                start_new_session=True,  # 脱离 mt 进程组，重启 mt 不会杀掉
            )
        except OSError as exc:
            raise CronAdminError(f"启动失败: {exc}") from exc
        finally:
            lf.close()
        rec = _RunRecord(
            line_raw=job.raw,
            command=job.command,
            pid=int(getattr(proc, "pid", 0) or 0),
            started_at=self.clock().strftime("%Y-%m-%d %H:%M:%S"),
            run_log=str(run_log),
            proc=proc,
        )
        self._runs.append(rec)
        self._runs = self._runs[-30:]
        return {"ok": True, **rec.status(), "paused": job.paused}

    # ---- AI 建议 ----
    def ai_suggest(self, base_hash: str, request: str) -> Dict[str, Any]:
        request = (request or "").strip()
        if not request:
            raise ValueError("请先描述你想怎么改")
        if len(request) > 2000:
            raise ValueError("描述太长（上限 2000 字）")
        current = self._read_checked(base_hash)
        self.run_log_dir.mkdir(parents=True, exist_ok=True)
        text = self.ai_runner(self.ai_engine, build_ai_prompt(current, request), self.run_log_dir)
        blocks = CRONTAB_BLOCK_RE.findall(text or "")
        if not blocks:
            raise CronAdminError("AI 没有返回 crontab 代码块：" + (text or "").strip()[:300])
        explanation = CRONTAB_BLOCK_RE.sub("", text).strip()
        payload = self._preview_payload(current, blocks[-1])
        payload["explanation"] = explanation
        payload["engine"] = {
            "engine": self.ai_engine.engine,
            "model": self.ai_engine.model,
            "effort": self.ai_engine.effort,
        }
        return payload


# ---------------------------------------------------------------------------
# HTTP 接口
# ---------------------------------------------------------------------------


class CronPreviewRequest(BaseModel):
    base_hash: str
    op: Optional[CronOp] = None
    new_text: Optional[str] = None


class CronApplyRequest(BaseModel):
    base_hash: str
    new_text: str


class CronRunRequest(BaseModel):
    base_hash: str
    line: int


class CronAiRequest(BaseModel):
    base_hash: str
    prompt: str


def _http(fn: Callable[[], Dict[str, Any]]) -> Dict[str, Any]:
    try:
        return fn()
    except CronConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except CronAdminError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc


def build_cron_router(admin: CronAdmin) -> APIRouter:
    router = APIRouter(prefix="/api/cron")

    @router.get("")
    def cron_snapshot() -> Dict[str, Any]:
        return _http(admin.snapshot)

    @router.post("/preview")
    def cron_preview(req: CronPreviewRequest) -> Dict[str, Any]:
        return _http(lambda: admin.preview(req.base_hash, op=req.op, new_text=req.new_text))

    @router.post("/apply")
    def cron_apply(req: CronApplyRequest) -> Dict[str, Any]:
        return _http(lambda: admin.apply(req.base_hash, req.new_text))

    @router.get("/log")
    def cron_log(line: int, base_hash: str, lines: int = 200) -> Dict[str, Any]:
        return _http(lambda: admin.log_tail(base_hash, line, lines))

    @router.post("/run")
    def cron_run(req: CronRunRequest) -> Dict[str, Any]:
        return _http(lambda: admin.run_now(req.base_hash, req.line))

    @router.post("/ai-suggest")
    def cron_ai_suggest(req: CronAiRequest) -> Dict[str, Any]:
        return _http(lambda: admin.ai_suggest(req.base_hash, req.prompt))

    return router
