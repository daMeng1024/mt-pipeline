import subprocess
from pathlib import Path

from mt_pipeline.mr_deliver import stage_selected_files, zentao_note_delivered

ZT_CMD = "bash mr-create.sh --repo /r --title t --zentao task-1 --zentao-note-file /n.txt"
NO_ZT_CMD = "bash mr-create.sh --repo /r --title t"


def _run(status, command, stage="deliver"):
    return {"stage": stage, "status": status, "command": command}


def test_failed_deliver_with_zentao_not_counted():
    # 交付被 git diff --check 拦截失败：备注没写入，不能算写过
    runs = [_run("SUCCESS", NO_ZT_CMD), _run("FAILED", ZT_CMD)]
    assert zentao_note_delivered(runs) is False


def test_success_deliver_with_zentao_counted():
    assert zentao_note_delivered([_run("SUCCESS", ZT_CMD)]) is True


def test_dry_run_and_other_stage_not_counted():
    runs = [
        _run("SUCCESS", ZT_CMD + " --dry-run"),
        _run("SUCCESS", ZT_CMD, stage="draft_mr"),
        _run("SUCCESS", "bash mr-create.sh --zentao-note-file /n.txt"),
    ]
    assert zentao_note_delivered(runs) is False


def test_empty():
    assert zentao_note_delivered([]) is False
    assert zentao_note_delivered(None) is False


def _init_git_repo(tmp_path: Path) -> Path:
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "-C", str(repo), "init"], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "t@example.com"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "tester"], check=True)
    (repo / "A.java").write_text("class A {}\n", encoding="utf-8")
    (repo / "B.java").write_text("class B {}\n", encoding="utf-8")
    (repo / "C.java").write_text("class C {}\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "--", "A.java", "B.java", "C.java"], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-m", "init"], check=True, capture_output=True)
    return repo


def test_stage_selected_files_handles_git_rm_and_modified(tmp_path: Path):
    repo = _init_git_repo(tmp_path)
    # 模拟 AI 用 git rm 删除 A.java（同时从磁盘与 index 移除），并修改 B.java、普通 rm 删除 C.java
    subprocess.run(["git", "-C", str(repo), "rm", "-q", "A.java"], check=True)
    (repo / "B.java").write_text("class B { int x = 1; }\n", encoding="utf-8")
    (repo / "C.java").unlink()

    rc, out = stage_selected_files(repo, ["A.java", "B.java", "C.java"])
    assert rc == 0, f"unexpected error: {out}"

    staged = subprocess.run(
        ["git", "-C", str(repo), "diff", "--cached", "--name-status"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    assert "D\tA.java" in staged
    assert "M\tB.java" in staged
    assert "D\tC.java" in staged


def test_stage_selected_files_all_git_rm_only(tmp_path: Path):
    repo = _init_git_repo(tmp_path)
    subprocess.run(["git", "-C", str(repo), "rm", "-q", "A.java"], check=True)
    rc, _ = stage_selected_files(repo, ["A.java"])
    assert rc == 0


def test_stage_selected_files_rejects_unknown_missing_path(tmp_path: Path):
    repo = _init_git_repo(tmp_path)
    rc, out = stage_selected_files(repo, ["NotExist.java"])
    assert rc != 0
    assert "NotExist.java" in out
