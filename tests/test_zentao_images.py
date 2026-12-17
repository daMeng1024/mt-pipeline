from __future__ import annotations

from pathlib import Path

from mt_pipeline.workspace import TaskWorkspace, is_chat_upload_filename
from mt_pipeline.zentao import hydrate_zentao_markdown_images


_PNG_1X1 = (
    b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01"
    b"\x08\x06\x00\x00\x00\x1f\x15\xc4\x89\x00\x00\x00\nIDATx\x9cc\x00\x01"
    b"\x00\x00\x05\x00\x01\r\n-\xb4\x00\x00\x00\x00IEND\xaeB`\x82"
)


def test_hydrate_zentao_images_copies_to_chat_dir_and_isolated_from_pow(tmp_path: Path):
    skill_root = tmp_path / "zentao-ops"
    scripts_dir = skill_root / "scripts"
    images_dir = skill_root / "images"
    scripts_dir.mkdir(parents=True)
    images_dir.mkdir(parents=True)
    fake_api = scripts_dir / "zentao_api.py"
    fake_api.write_text("# stub\n", encoding="utf-8")

    img1 = images_dir / "87770.png"
    img2 = images_dir / "75887.png"
    img3 = images_dir / "87350.png"
    for p in (img1, img2, img3):
        p.write_bytes(_PNG_1X1)

    outside_secret = tmp_path / "outside.png"
    outside_secret.write_bytes(_PNG_1X1)

    ws_root = tmp_path / "ws"
    ws = TaskWorkspace.ensure(ws_root, zentao_id="19009", title="移除爬虫无用代码", project="trade_cloud")

    raw_md = (
        "# [TASK-19009] 移除爬虫无用代码\n\n"
        f"[图片: {img1}]\n\n"
        "[图片: /zentao/file-read-75887.png]\n\n"
        "[图片: {87350.png}]\n\n"
        f"[图片: {outside_secret}]\n"
    )

    hydrated = hydrate_zentao_markdown_images(
        raw_md,
        task_id=6,
        workspace=ws,
        zentao_api_script=str(fake_api),
    )

    assert "![zentao-87770.png](/api/tasks/6/attachments/zentao-87770.png)" in hydrated
    assert "![zentao-75887.png](/api/tasks/6/attachments/zentao-75887.png)" in hydrated
    assert "![zentao-87350.png](/api/tasks/6/attachments/zentao-87350.png)" in hydrated
    # 非受信目录图片保持原文，禁止越权复制暴露
    assert f"[图片: {outside_secret}]" in hydrated
    assert not (ws.chat_uploads_dir / "zentao-outside.png").exists()

    for fname in ("zentao-87770.png", "zentao-75887.png", "zentao-87350.png"):
        resolved = ws.resolve_attachment_path(fname)
        assert resolved is not None and resolved.is_file()
        assert is_chat_upload_filename(fname) is True

    # 确保禅道题面图绝不会被算进真实自测证据清单（不污染 Proof of Work）
    assert ws.list_real_evidence_files() == []
