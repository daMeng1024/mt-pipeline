"""把 xlsx 转成 AI 能直接读的 Markdown 表格。只用标准库，不依赖 openpyxl。"""

from __future__ import annotations

import posixpath
import re
import zipfile
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from xml.etree import ElementTree as ET

MAX_ROWS = 2000
_REL_ID = re.compile(r"\{.*relationships\}id$")


def _split_ref(ref: str) -> Tuple[str, int]:
    m = re.match(r"([A-Z]+)(\d+)$", ref)
    return (m[1], int(m[2])) if m else ("", 0)


def _col_no(col: str) -> int:
    n = 0
    for ch in col:
        n = n * 26 + ord(ch) - 64
    return n


def _on(node: Optional[ET.Element]) -> bool:
    return node is not None and node.get("val", "1") not in ("0", "false")


def _rich_text(node: ET.Element) -> str:
    """拼出单元格文字。划掉的部分用 ~~ ~~ 标出，避免把作废规则当成有效规则。"""
    runs = node.findall("{*}r")
    if not runs:
        return "".join(t.text or "" for t in node.findall("{*}t"))
    out = []
    for run in runs:
        text = "".join(t.text or "" for t in run.findall("{*}t"))
        out.append(f"~~{text}~~" if text.strip() and _on(run.find("{*}rPr/{*}strike")) else text)
    return "".join(out)


def _strike_styles(z: zipfile.ZipFile) -> set:
    if "xl/styles.xml" not in z.namelist():
        return set()
    root = ET.fromstring(z.read("xl/styles.xml"))
    fonts = [_on(f.find("{*}strike")) for f in root.findall("{*}fonts/{*}font")]
    return {
        str(i) for i, xf in enumerate(root.findall("{*}cellXfs/{*}xf"))
        if (n := int(xf.get("fontId") or 0)) < len(fonts) and fonts[n]
    }


def _cell_text(cell: ET.Element, shared: List[str], strikes: set) -> str:
    kind = cell.get("t")
    value = cell.findtext("{*}v") or ""
    if kind == "s":
        text = shared[int(value)] if value else ""
    elif kind == "inlineStr":
        node = cell.find("{*}is")
        text = _rich_text(node) if node is not None else ""
    elif kind == "b":
        text = "TRUE" if value == "1" else "FALSE"
    else:
        text = value
    text = text.strip()
    return f"~~{text}~~" if text and "~~" not in text and cell.get("s") in strikes else text


def _sheets(z: zipfile.ZipFile) -> List[Tuple[str, bool, str]]:
    rels = {
        r.get("Id"): r.get("Target") or ""
        for r in ET.fromstring(z.read("xl/_rels/workbook.xml.rels"))
    }
    out = []
    for sheet in ET.fromstring(z.read("xl/workbook.xml")).findall("{*}sheets/{*}sheet"):
        rid = next((v for k, v in sheet.attrib.items() if _REL_ID.match(k)), "")
        target = rels.get(rid, "")
        path = target.lstrip("/") if target.startswith("/") else posixpath.normpath(f"xl/{target}")
        if path in z.namelist():
            out.append((sheet.get("name") or path, sheet.get("state", "visible") != "visible", path))
    return out


def _render_sheet(root: ET.Element, shared: List[str], strikes: set) -> List[str]:
    rows: Dict[int, Dict[str, str]] = {}
    for cell in root.findall("{*}sheetData/{*}row/{*}c"):
        col, row = _split_ref(cell.get("r") or "")
        text = _cell_text(cell, shared, strikes)
        if col and text:
            rows.setdefault(row, {})[col] = text
    # 纵向合并的单元格只有首行有值，逐行补上，否则后面几行看不出属于哪一类。
    for merge in root.findall("{*}mergeCells/{*}mergeCell"):
        start, _, end = (merge.get("ref") or "").partition(":")
        (col, top), (_, bottom) = _split_ref(start), _split_ref(end)
        text = rows.get(top, {}).get(col)
        if text and bottom > top:
            for row in range(top + 1, bottom + 1):
                if row in rows:
                    rows[row].setdefault(col, text)
    if not rows:
        return ["（空表）"]
    cols = sorted({c for r in rows.values() for c in r}, key=_col_no)
    lines = ["| 行 | " + " | ".join(cols) + " |", "|" + " --- |" * (len(cols) + 1)]
    for row in sorted(rows)[:MAX_ROWS]:
        cells = [re.sub(r"\s*\n\s*", "<br>", rows[row].get(c, "")).replace("|", "\\|") for c in cols]
        lines.append(f"| {row} | " + " | ".join(cells) + " |")
    if len(rows) > MAX_ROWS:
        lines += ["", f"（共 {len(rows)} 行，只转出前 {MAX_ROWS} 行，其余请看原文件）"]
    return lines


def xlsx_to_markdown(path: Path, *, media_dir: Path) -> str:
    """转出全部工作表。表里的图片解到 media_dir，批注没有转出时会写明。"""
    with zipfile.ZipFile(path) as z:
        names = z.namelist()
        shared = []
        if "xl/sharedStrings.xml" in names:
            shared = [_rich_text(si) for si in ET.fromstring(z.read("xl/sharedStrings.xml")).findall("{*}si")]
        strikes = _strike_styles(z)
        lines = [f"# {path.name}", "", "> 由原表自动转成文字。`~~ ~~` 是原表里划掉的内容，日期按 Excel 序号显示。"]
        for title, hidden, part in _sheets(z):
            lines += ["", f"## 工作表：{title}{'（隐藏）' if hidden else ''}", ""]
            lines += _render_sheet(ET.fromstring(z.read(part)), shared, strikes)
        images = [n for n in names if n.startswith("xl/media/") and not n.endswith("/")]
        if images:
            media_dir.mkdir(parents=True, exist_ok=True)
            lines += ["", "## 表内图片", ""]
            for name in images:
                target = media_dir / posixpath.basename(name)
                target.write_bytes(z.read(name))
                lines.append(f"- `{target}`")
        if any(re.match(r"xl/(threadedComments/|comments)", n) for n in names):
            lines += ["", "（原表有批注，没有转出，请看原文件）"]
    return "\n".join(lines) + "\n"
