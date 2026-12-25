"""接单时把禅道里引用的 Seafile 文件下载到任务目录，让后续各阶段能直接读到。"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Callable, List, Optional, Tuple
from urllib.parse import quote, unquote, urlsplit

from mt_pipeline.xlsx_text import xlsx_to_markdown

SECTION = "## 需求附件（Seafile）"
_URL_RE = re.compile(r"https?://[\w.-]*seafile[\w.-]*(?::\d+)?/[^\s<>\"'`|，。；、：！？）】》]*", re.I)
_FILE_PATH_RE = re.compile(r"^/(?:lib/[\w-]+/file/.|f/\w|smart-link/\w)", re.I)
# 这些格式 AI 的读文件工具能直接打开，不用转换。
_READABLE = {".md", ".txt", ".csv", ".json", ".sql", ".xml", ".html", ".pdf",
             ".png", ".jpg", ".jpeg", ".gif", ".webp"}


class SeafileError(RuntimeError):
    pass


@dataclass
class SeafileDoc:
    url: str
    path: Path
    read_path: Optional[Path]  # AI 应读的文件，None 表示没法直接读
    stale: str = ""  # 本次没下载成功，沿用本地旧文件时的原因


def find_links(text: str) -> Tuple[List[str], List[str]]:
    """返回 (文件链接, 其他 Seafile 链接)，按出现顺序去重。"""
    files: List[str] = []
    others: List[str] = []
    for m in _URL_RE.finditer(text or ""):
        url = m.group(0).rstrip(".,;:")
        if url.endswith(")") and url.count(")") > url.count("("):
            url = url[:-1]
        bucket = files if _FILE_PATH_RE.match(urlsplit(url).path) else others
        if url not in bucket:
            bucket.append(url)
    return files, others


def _file_name(url: str) -> str:
    path = urlsplit(url).path.rstrip("/")
    last = unquote(path.rsplit("/", 1)[-1])
    if not path.startswith("/lib/"):
        return f"seafile-{last[:12]}"  # 分享链接里没有文件名，下载后按内容补扩展名
    return re.sub(r'[\\/:*?"<>|\x00-\x1f`]', "_", last).lstrip(".") or "seafile-file"


def _guess_suffix(path: Path) -> str:
    head = path.read_bytes()[:8]
    if head.startswith(b"%PDF"):
        return ".pdf"
    if head.startswith(b"\x89PNG"):
        return ".png"
    if head.startswith(b"\xff\xd8"):
        return ".jpg"
    if head.startswith(b"PK"):
        import zipfile

        with zipfile.ZipFile(path) as z:
            tops = {n.split("/", 1)[0] for n in z.namelist()}
        return next((ext for top, ext in (("xl", ".xlsx"), ("word", ".docx"), ("ppt", ".pptx"))
                     if top in tops), ".zip")
    return ""


def download_file(script: str, url: str, out: Path) -> None:
    """调用本机 seafile-download 脚本。账号由脚本自己读取，这里不接触。"""
    if not script or not Path(script).expanduser().is_file():
        raise SeafileError("没有配置可用的下载脚本（config.yaml 的 paths.seafile_download_script）")
    parts = urlsplit(url)
    target = quote(url, safe="%/:=&?~#+!$,;'@()*[]")
    # dl=1 直接返回原文件，不受预览页格式影响。
    if not parts.path.startswith("/smart-link/") and "dl=1" not in parts.query:
        target += ("&" if parts.query else "?") + "dl=1"
    try:
        proc = subprocess.run(
            [sys.executable, str(Path(script).expanduser()), "--url", target, "--out", str(out)],
            capture_output=True, text=True, timeout=120,
            env={**os.environ, "NO_PROXY": "*", "no_proxy": "*"},  # 内网地址，不走代理
        )
    except subprocess.TimeoutExpired as exc:
        raise SeafileError("下载超过 120 秒") from exc
    try:
        info = json.loads(proc.stdout)
    except json.JSONDecodeError:
        info = {}
    if proc.returncode != 0 or not info.get("ok") or not out.is_file() or not out.stat().st_size:
        raise SeafileError(str(info.get("error") or "拿到的是网页而不是文件，可能文件已移动、删除或没有权限")[:200])


def _readable(path: Path) -> Optional[Path]:
    suffix = path.suffix.lower()
    if suffix in (".xlsx", ".xlsm"):
        md = path.with_name(path.name + ".md")
        try:
            md.write_text(
                xlsx_to_markdown(path, media_dir=path.with_name(path.name + "-图片")), encoding="utf-8"
            )
        except Exception as exc:
            raise SeafileError(f"Excel 内容读不出来：{exc}") from exc
        return md
    return path if suffix in _READABLE else None


def fetch_docs(
    text: str, *, script: str, target_dir: Path,
    downloader: Callable[[str, str, Path], None] = download_file,
) -> List[SeafileDoc]:
    """下载全部文件链接。任一份既下载不到、本地也没有时抛错，不带着缺失的规则往下跑。"""
    links, _ = find_links(text)
    docs: List[SeafileDoc] = []
    failed: List[str] = []
    used: set = set()
    for url in links:
        name = _file_name(url)
        stem, dot, ext = name.rpartition(".")
        n = 2
        while name in used:
            name = f"{stem}-{n}.{ext}" if dot else f"{ext}-{n}"
            n += 1
        used.add(name)
        target_dir.mkdir(parents=True, exist_ok=True)
        path = target_dir / name
        part = target_dir / f".{name}.part"
        stale = ""
        try:
            try:
                downloader(script, url, part)
                if not path.suffix:
                    path = path.with_name(name + _guess_suffix(part))
                part.replace(path)
            except SeafileError as exc:
                if not path.is_file():
                    path = next((p for p in sorted(target_dir.glob(f"{name}.*"))
                                 if not p.name.endswith((".md", ".part")) and p.is_file()), path)
                if not path.is_file():
                    raise
                stale = str(exc)
            docs.append(SeafileDoc(url, path, _readable(path), stale))
        except SeafileError as exc:
            failed.append(f"《{name}》{exc}")
        finally:
            part.unlink(missing_ok=True)
    if failed:
        raise SeafileError(
            f"禅道引用的 Seafile 文件没拿到，已停在接单，避免按缺失的规则出方案：{'；'.join(failed)}。"
            f"处理后重试接单，或把文件按同名放进 {target_dir} 再重试"
        )
    return docs


def add_section(zentao_md: str, docs: List[SeafileDoc]) -> str:
    """在原始描述前插入附件清单。放在前面，是因为后续提示词只截取 zentao.md 的开头部分。"""
    _, others = find_links(zentao_md)
    if not docs and not others:
        return zentao_md
    lines = [SECTION, ""]
    if docs:
        lines += ["以下文件是需求的一部分，已下载到本机。动手前先完整读完，"
                  "文件里已经写明的规则不要再列为待确认。", ""]
    for doc in docs:
        if doc.read_path == doc.path:
            lines.append(f"- {doc.path.name}：读 `{doc.path}`")
        elif doc.read_path:
            lines.append(f"- {doc.path.name}：读 `{doc.read_path}`（原文件 `{doc.path}`）")
        else:
            lines.append(f"- {doc.path.name}：⚠️ 这种格式没有自动转成文字，原文件 `{doc.path}`")
        if doc.stale:
            when = datetime.fromtimestamp(doc.path.stat().st_mtime).strftime("%Y-%m-%d %H:%M:%S")
            lines.append(f"  - ⚠️ 本次没下载成功，用的是本地 {when} 的文件：{doc.stale}")
    for url in others:
        lines.append(f"- ⚠️ 不是单个文件的链接，没有下载：{url}")
    block = "\n".join(lines) + "\n\n"
    head, marker, tail = zentao_md.partition("## 原始描述")
    return f"{head}{block}{marker}{tail}" if marker else f"{zentao_md.rstrip()}\n\n{block}"


def prompt_section(zentao_md: str) -> str:
    """取出附件清单，给不带禅道原文的提示词用。"""
    m = re.search(rf"(?ms)^{re.escape(SECTION)}\n.*?(?=^## |\Z)", zentao_md)
    return f"\n{m.group(0).strip()}\n" if m else ""
