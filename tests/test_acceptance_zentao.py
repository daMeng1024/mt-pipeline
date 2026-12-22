"""使用临时禅道模块模拟真实子进程，禁止任何网络访问。"""
import hashlib

from mt_pipeline.acceptance_confirmation import _attachment, _zentao
from mt_pipeline.acceptance_zentao import summary_html
from mt_pipeline.config import AppConfig


def test_attachment_preserves_markdown_and_redacts_private_lines():
    report = "# 标题\n\n| 验收项 | 结果 |\n|---|---|\n| **查询** | 通过 |\n\n```\n示例\n```\n"
    assert _attachment(report, 3)["content"] == report
    result = _attachment(report + "Cookie: sample\n/tmp/test\n{{file:/etc/hosts}}\n", 3)
    assert result["redacted"] and result["content"] == report + "[已隐藏敏感内容]\n" * 3
    assert result["sha256"] == hashlib.sha256(result["content"].encode()).hexdigest()


def test_isolated_note_upload_form_and_download(tmp_path):
    script = tmp_path / "zentao_api.py"
    script.write_text("""
from pathlib import Path
from io import BytesIO
from urllib.parse import parse_qs
root = Path(__file__).parent
_session_base = 'https://example.invalid/zentao'

def _get_session_id():
    return 'example'

def _upload_editor_image(path, uid):
    assert uid == 'editor'
    (root / 'uploaded').write_bytes(Path(path).read_bytes())
    return '/zentao/file-read-41.md'

class Opener:
    def open(self, req, timeout):
        if isinstance(req, str):
            if '/file-download-41.html?' in req:
                return BytesIO((root / 'uploaded').read_bytes())
            assert '/action-comment-bug-53.html?' in req
            return BytesIO(b'<input name="uid" value="editor"><textarea name="actioncomment">')
        assert '/action-comment-bug-53.html?' in req.full_url
        fields = parse_qs(req.data.decode())
        assert list(fields) == ['actioncomment']
        (root / 'comment').write_text(fields['actioncomment'][0])
        return BytesIO(b'ok')
_url_opener = Opener()
""")
    cfg = AppConfig(paths={"zentao_api_script": str(script)})
    path = tmp_path / "acceptance-4.md"
    path.write_text("# 测试环境验收\n**通过**\n")
    note = "【测试环境验收】\n通过\n<img src=x> & 1 < 2\n验收记录 #4"
    assert _zentao(cfg, {}, "send", target="bug-53", path=str(path), note=note)
    body = (tmp_path / "comment").read_text()
    assert body.startswith(summary_html(note))
    assert "<strong>" in body and "<li>&lt;img src=x&gt; &amp; 1 &lt; 2</li>" in body
    assert '<a href="https://example.invalid/zentao/file-download-41.html"' in body
    assert "acceptance-4.md</a>" in body
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    assert _zentao(cfg, {}, "verify", file_id="41", digest=digest)
    (tmp_path / "uploaded").write_bytes(b"changed")
    assert not _zentao(cfg, {}, "verify", file_id="41", digest=digest)
