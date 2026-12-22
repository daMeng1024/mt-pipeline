"""验收专用禅道备注。独立进程隔离禅道脚本的登录状态和标准输出。"""

from __future__ import annotations

import hashlib
import html
import importlib.util
import json
import re
import sys
import urllib.parse
import urllib.request
from pathlib import Path


def summary_html(note: str) -> str:
    """仅模板产生 HTML，报告内容只作为文字。"""
    title, verdict, *items, marker = map(html.escape, note.splitlines())
    parts = [f"<p><strong>{title}</strong></p>", f"<p>{verdict}</p>"]
    if items:
        parts.append("<ul>" + "".join(f"<li>{item}</li>" for item in items) + "</ul>")
    parts.append(f"<p>{marker}</p>")
    return "".join(parts)


def post_note(z, target: str, sid: str, path: Path, note: str) -> None:
    if not re.fullmatch(r"(task|bug)-[0-9]+", target) or path.suffix != ".md":
        raise ValueError("验收对象或附件格式错误")
    form = f"{z._session_base}/action-comment-{target}.html?zentaosid={sid}"
    with z._url_opener.open(form, timeout=15) as response:
        page = response.read().decode("utf-8", "replace")
    if "actioncomment" not in page:
        raise ValueError("禅道备注表单不可用")
    match = re.search(r'name="uid"\s+value="([^"]+)"|file-ajaxUpload-([^."\s]+)\.html', page)
    uid = (match[1] or match[2]) if match else z._get_editor_uid()
    uploaded = z._upload_editor_image(str(path), uid)
    file_id = re.search(r"/file-read-([0-9]+)\.", urllib.parse.urlsplit(uploaded).path)
    if not file_id:
        raise ValueError("未获取禅道附件编号")
    link = f"{z._session_base}/file-download-{file_id[1]}.html"
    body = summary_html(note) + (
        f'<p>完整验收报告：<a href="{html.escape(link)}" target="_blank">{html.escape(path.name)}</a></p>'
    )
    req = urllib.request.Request(form, data=urllib.parse.urlencode({"actioncomment": body}).encode())
    with z._url_opener.open(req, timeout=20) as response:
        response.read()


def check_download(z, sid: str, file_id: str, digest: str) -> None:
    if not re.fullmatch(r"[0-9]+", file_id):
        raise ValueError("附件编号错误")
    url = f"{z._session_base}/file-download-{file_id}.html?zentaosid={sid}"
    with z._url_opener.open(url, timeout=20) as response:
        data = response.read(10 * 1024 * 1024 + 1)
    if hashlib.sha256(data).hexdigest() != digest:
        raise ValueError("附件与预览不一致")


def main() -> None:
    script, mode = sys.argv[1:]
    spec = importlib.util.spec_from_file_location("zentao_api", script)
    z = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(z)
    payload = json.load(sys.stdin)
    sid = z._get_session_id()
    if not sid:
        raise RuntimeError("禅道登录失败")
    if mode == "send":
        post_note(z, payload["target"], sid, Path(payload["path"]), payload["note"])
    elif mode == "verify":
        check_download(z, sid, payload["file_id"], payload["digest"])
    else:
        raise ValueError("未知操作")


if __name__ == "__main__":
    main()
