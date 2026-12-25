from __future__ import annotations

import subprocess
import zipfile
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from mt_pipeline import seafile_docs
from mt_pipeline.app import create_app
from mt_pipeline.config import (
    AppConfig,
    NotificationsConfig,
    PathsConfig,
    RepoPoolEntry,
    StageEngineConfig,
)
from mt_pipeline.prompts import build_analyze_prompt, build_clarify_prompt, build_implement_prompt
from mt_pipeline.seafile_docs import SeafileError, add_section, fetch_docs, find_links, prompt_section
from mt_pipeline.workspace import TaskWorkspace
from mt_pipeline.xlsx_text import xlsx_to_markdown
from mt_pipeline.zentao import _strip_html, render_zentao_markdown

BASE = "http://seafile.example.cn:8000/lib/c09639aa-359f/file/"
XLSX = BASE + "2.%20%E5%8F%91%E8%B4%A7/%E8%A7%84%E5%88%99(1).xlsx"
NS = 'xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"'
REL = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"


def make_xlsx(path: Path, *, image: bool = False) -> None:
    files = {
        "xl/workbook.xml": f'<workbook {NS} xmlns:r="{REL}"><sheets>'
        '<sheet name="规则" sheetId="1" r:id="rId1"/>'
        '<sheet name="旧版" sheetId="2" state="hidden" r:id="rId2"/></sheets></workbook>',
        "xl/_rels/workbook.xml.rels": '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" Target="worksheets/sheet1.xml"/>'
        '<Relationship Id="rId2" Target="/xl/worksheets/sheet2.xml"/></Relationships>',
        "xl/sharedStrings.xml": f"<sst {NS}><si><t>数量</t></si><si><t>第一行\n第二|行</t></si>"
        "<si><r><t>保留</t></r><r><rPr><strike/></rPr><t>作废</t></r></si><si><t>整格作废</t></si></sst>",
        "xl/styles.xml": f'<styleSheet {NS}><fonts><font/><font><strike/></font></fonts>'
        '<cellXfs><xf fontId="0"/><xf fontId="1"/></cellXfs></styleSheet>',
        "xl/worksheets/sheet1.xml": f'<worksheet {NS}><sheetData>'
        '<row r="1"><c r="A1" t="s"><v>0</v></c><c r="B1" t="s"><v>1</v></c></row>'
        '<row r="2"><c r="B2" t="s"><v>2</v></c><c r="AA2"><v>42</v></c></row>'
        '<row r="4"><c r="B4" t="s" s="1"><v>3</v></c><c r="C4" t="inlineStr"><is><t>内联</t></is></c></row>'
        '</sheetData><mergeCells><mergeCell ref="A1:A2"/></mergeCells></worksheet>',
        "xl/worksheets/sheet2.xml": f"<worksheet {NS}><sheetData/></worksheet>",
    }
    with zipfile.ZipFile(path, "w") as z:
        for name, text in files.items():
            z.writestr(name, text)
        if image:
            z.writestr("xl/media/image1.png", b"\x89PNG")


def fake_download(script: str, url: str, out: Path) -> None:
    make_xlsx(out)


def broken_download(script: str, url: str, out: Path) -> None:
    out.write_text("<!DOCTYPE html>")
    raise SeafileError("没有权限")


def test_link_address_survives_html_to_text() -> None:
    raw = f'<p>详见 <a href="{XLSX}" target="_blank">Seafile：规则.xlsx</a></p>'
    assert XLSX not in _strip_html(raw)  # 验收备注等处的比对口径不变
    assert XLSX in _strip_html(raw, keep_links=True)
    same = '<a href="http://a.cn/x">http://a.cn/x</a>'
    assert _strip_html(same, keep_links=True) == "http://a.cn/x"
    img = '<a href="http://a.cn/x"><img src="/p.png"></a>'
    assert "[图片: /p.png]" in _strip_html(img, keep_links=True)


def test_links_come_from_description_comments_and_notes_not_history() -> None:
    other = BASE + "b.pdf"
    _, md = render_zentao_markdown(
        item_type="task", zentao_id="1", zentao_url="https://z.cn/1",
        data={"task": {"name": "t", "desc": f'<a href="{XLSX}">规则</a>'},
              "actions": [{"actor": "pm", "date": "d", "comment": f'<a href="{other}">图</a>',
                           "history": [{"old": f'<a href="{BASE}old.xlsx">旧</a>'}]}]},
        user_notes=f"另见{BASE}补充.md，谢谢",
    )
    assert find_links(md)[0] == [XLSX, other, BASE + "补充.md"]


def test_only_file_links_are_downloaded() -> None:
    folder = "http://seafile.example.cn:8000/library/c09639aa/abc/"
    files, others = find_links(f"[规则]({XLSX}) {folder} http://seafile.example.cn:8000/f/ab12cd/ {XLSX} http://a.cn/lib/x/file/y")
    assert files == [XLSX, "http://seafile.example.cn:8000/f/ab12cd/"]
    assert others == [folder]


def test_download_converts_excel_and_lists_it_before_description(tmp_path: Path) -> None:
    text = f"# t\n\n## 原始描述（待核实）\n\n{'长' * 7000} {XLSX}\n"
    docs = fetch_docs(text, script="s", target_dir=tmp_path, downloader=fake_download)
    assert [d.path.name for d in docs] == ["规则(1).xlsx"]
    md = add_section(text, docs)
    assert str(tmp_path / "规则(1).xlsx.md") in md[:6000]  # 提示词只取前 6000 字
    assert "数量" in docs[0].read_path.read_text()
    section = prompt_section(md)
    assert str(docs[0].read_path) in section and "长" not in section
    assert not list(tmp_path.glob(".*.part"))


def test_same_name_from_two_folders_kept_apart(tmp_path: Path) -> None:
    docs = fetch_docs(f"{BASE}a/x.xlsx {BASE}b/x.xlsx", script="s", target_dir=tmp_path, downloader=fake_download)
    assert [d.path.name for d in docs] == ["x.xlsx", "x-2.xlsx"]


def test_share_link_gets_suffix_from_content_and_can_fall_back(tmp_path: Path) -> None:
    url = "http://seafile.example.cn/f/ab12cd/"
    first = fetch_docs(url, script="s", target_dir=tmp_path, downloader=fake_download)[0]
    assert first.path.name == "seafile-ab12cd.xlsx" and first.read_path
    again = fetch_docs(url, script="s", target_dir=tmp_path, downloader=broken_download)[0]
    assert again.path == first.path and again.stale


def test_missing_file_stops_and_manual_copy_unblocks(tmp_path: Path) -> None:
    with pytest.raises(SeafileError, match="规则\\(1\\).xlsx.*没有权限") as err:
        fetch_docs(XLSX, script="s", target_dir=tmp_path, downloader=broken_download)
    assert str(tmp_path) in str(err.value)
    assert not list(tmp_path.iterdir())
    make_xlsx(tmp_path / "规则(1).xlsx")
    docs = fetch_docs(XLSX, script="s", target_dir=tmp_path, downloader=broken_download)
    assert "本次没下载成功" in add_section("## 原始描述\n", docs)


def test_unreadable_excel_stops_and_unknown_format_is_flagged(tmp_path: Path) -> None:
    def junk(script: str, url: str, out: Path) -> None:
        out.write_bytes(b"not a zip")

    with pytest.raises(SeafileError, match="读不出来"):
        fetch_docs(XLSX, script="s", target_dir=tmp_path, downloader=junk)
    docs = fetch_docs(BASE + "a.docx", script="s", target_dir=tmp_path, downloader=junk)
    assert "没有自动转成文字" in add_section("## 原始描述\n", docs)


def test_no_links_changes_nothing(tmp_path: Path) -> None:
    text = "# t\n\n## 原始描述\n\n无附件\n"
    assert fetch_docs(text, script="", target_dir=tmp_path / "a") == []
    assert add_section(text, []) == text and prompt_section(text) == ""
    assert not (tmp_path / "a").exists()


def test_xlsx_keeps_meaning(tmp_path: Path) -> None:
    make_xlsx(tmp_path / "r.xlsx", image=True)
    md = xlsx_to_markdown(tmp_path / "r.xlsx", media_dir=tmp_path / "m")
    assert "| 行 | A | B | C | AA |" in md
    assert "| 1 | 数量 | 第一行<br>第二\\|行 |  |  |" in md
    assert "| 2 | 数量 | 保留~~作废~~ |  | 42 |" in md  # 合并单元格补齐，划掉的标出
    assert "| 4 |  | ~~整格作废~~ | 内联 |  |" in md
    assert "旧版（隐藏）" in md and "（空表）" in md
    assert (tmp_path / "m/image1.png").is_file() and str(tmp_path / "m/image1.png") in md


def _script(tmp_path: Path, body: str) -> str:
    path = tmp_path / "dl.py"
    path.write_text("import json,os,sys\na=sys.argv\nurl,out=a[a.index('--url')+1],a[a.index('--out')+1]\n" + body)
    return str(path)


def test_script_call_uses_direct_link_and_skips_proxy(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("no_proxy", "localhost")
    script = _script(tmp_path, "open(out,'w').write(url+' '+os.environ['no_proxy'])\nprint(json.dumps({'ok':True}))\n")
    out = tmp_path / "o"
    seafile_docs.download_file(script, BASE + "补充(1).md", out)
    assert out.read_text() == BASE + "%E8%A1%A5%E5%85%85(1).md?dl=1 *"
    seafile_docs.download_file(script, "http://seafile.example.cn/smart-link/ab/", out)
    assert "dl=1" not in out.read_text()


def test_script_failure_reasons(tmp_path: Path) -> None:
    out = tmp_path / "o"
    with pytest.raises(SeafileError, match="seafile_download_script"):
        seafile_docs.download_file("", XLSX, out)
    page = _script(tmp_path, "open(out,'w').write('<html>')\nprint(json.dumps({'ok':False}))\nsys.exit(2)\n")
    with pytest.raises(SeafileError, match="网页而不是文件"):
        seafile_docs.download_file(page, XLSX, out)
    crash = _script(tmp_path, "sys.exit(1)\n")
    with pytest.raises(SeafileError):
        seafile_docs.download_file(crash, XLSX, tmp_path / "none")


def test_intake_stops_before_ai_and_retry_continues(tmp_path: Path, monkeypatch) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    cfg = AppConfig(
        paths=PathsConfig(
            db_path=str(tmp_path / "t.db"), log_dir=str(tmp_path / "logs"),
            agent_workspace_root=str(tmp_path / "ws"), templates_dir=str(tmp_path / "none"),
        ),
        notifications=NotificationsConfig(enabled=False),
        engines={k: StageEngineConfig(engine="mock", readonly=True) for k in ("clarify", "analyze")},
        repo_pool=[RepoPoolEntry(name="slot", project="trade_cloud", path=str(repo))],
    )
    app = create_app(cfg)
    client, runner = TestClient(app), app.state.ctx.runner
    monkeypatch.setitem(fetch_docs.__kwdefaults__, "downloader", broken_download)
    task_id = client.post("/api/tasks", json={
        "zentao_ref": "task-19131", "project": "trade_cloud", "skip_zentao_fetch": True,
        "manual_title": "拆单", "manual_desc": f"见 {XLSX}", "auto_start": True,
    }).json()["task"]["id"]
    runner.wait_for_idle(task_id, timeout=10)
    task = client.get(f"/api/tasks/{task_id}").json()["task"]
    assert (task["status"], task["current_stage"]) == ("FAILED", "intake")
    assert "没有权限" in task["error_message"]
    assert [r["stage"] for r in runner.db.list_step_runs(task_id)] == ["intake"]

    monkeypatch.setitem(fetch_docs.__kwdefaults__, "downloader", fake_download)
    assert client.post(f"/api/tasks/{task_id}/retry", json={"stage": "intake"}).status_code == 200
    runner.wait_for_idle(task_id, timeout=10)
    task = client.get(f"/api/tasks/{task_id}").json()["task"]
    assert task["status"] == "WAIT_PLAN_APPROVAL"
    ws = TaskWorkspace(tmp_path / "ws", task["workspace_dir"])
    doc = str(ws.docs_dir / "attachments/规则(1).xlsx.md")
    assert Path(doc).is_file()
    common = {"config": cfg, "task": task, "workspace": ws, "repo_path": repo}
    assert doc in build_clarify_prompt(**common)
    assert doc in build_analyze_prompt(**common)
    assert doc in build_implement_prompt(**common)
