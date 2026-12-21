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


def test_check_worktree_whitespace_allows_head_crlf_and_strips_spaces(tmp_path: Path):
    from mt_pipeline.mr_deliver import _with_cr_at_eol_env, check_worktree_whitespace

    repo = _init_git_repo(tmp_path)
    subprocess.run(["git", "-C", str(repo), "config", "core.autocrlf", "false"], check=True)
    crlf = repo / "Legacy.jsp"
    crlf.write_bytes(b"line1\r\nline2\r\n")
    subprocess.run(["git", "-C", str(repo), "add", "--", "Legacy.jsp"], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-m", "add crlf"], check=True, capture_output=True)

    # 沿用原 CRLF 换行风格新增行 → 预检通过且 env 自动注入 core.whitespace=cr-at-eol
    crlf.write_bytes(b"line1\r\nline2\r\nline3\r\n")
    rc, out, _ = check_worktree_whitespace(repo, ["Legacy.jsp"], auto_fix=False)
    assert rc == 0, f"unexpected CRLF false positive: {out}"
    env = _with_cr_at_eol_env({}, repo, ["Legacy.jsp"])
    assert env.get("GIT_CONFIG_COUNT") == "1"
    assert env.get("GIT_CONFIG_KEY_0") == "core.whitespace"
    assert env.get("GIT_CONFIG_VALUE_0") == "cr-at-eol"

    # 若混入真实行尾空格 → auto_fix=False 仍应拦截，auto_fix=True 剥离空格同时保留 CRLF
    crlf.write_bytes(b"line1\r\nline2\r\nline3  \r\n")
    rc_bad, out_bad, _ = check_worktree_whitespace(repo, ["Legacy.jsp"], auto_fix=False)
    assert rc_bad != 0 and "trailing whitespace" in out_bad
    rc_fix, out_fix, fixed = check_worktree_whitespace(repo, ["Legacy.jsp"], auto_fix=True)
    assert rc_fix == 0, out_fix
    assert fixed == ["Legacy.jsp"]
    assert crlf.read_bytes() == b"line1\r\nline2\r\nline3\r\n"

    # 普通 LF 文件不应注入 cr-at-eol
    assert _with_cr_at_eol_env({}, repo, ["A.java"]) == {}


def test_stage_selected_files_retries_transient_index_lock(tmp_path: Path, monkeypatch):
    import types
    import mt_pipeline.mr_deliver as mod

    repo = _init_git_repo(tmp_path)
    (repo / "B.java").write_text("class B { int v = 2; }\n", encoding="utf-8")
    calls = {"add": 0}
    slept = []
    real_run = subprocess.run

    def fake_run(cmd, *args, **kwargs):
        if "add" in cmd:
            calls["add"] += 1
            if calls["add"] <= 2:
                return types.SimpleNamespace(
                    returncode=128,
                    stdout="",
                    stderr="fatal: Unable to create '.git/index.lock': File exists.",
                )
        return real_run(cmd, *args, **kwargs)

    monkeypatch.setattr(mod.subprocess, "run", fake_run)
    monkeypatch.setattr(mod.time, "sleep", lambda s: slept.append(s))

    rc, out = stage_selected_files(repo, ["B.java"])
    assert rc == 0, out
    assert calls["add"] == 3
    assert len(slept) == 2


def test_repo_pool_status_uses_no_optional_locks(tmp_path: Path, monkeypatch):
    import mt_pipeline.repo_pool as rp_mod

    repo = _init_git_repo(tmp_path)
    seen_cmds = []
    real_run = subprocess.run

    def fake_run(cmd, *args, **kwargs):
        seen_cmds.append(list(cmd))
        return real_run(cmd, *args, **kwargs)

    monkeypatch.setattr(rp_mod.subprocess, "run", fake_run)
    rp_mod.inspect_repo(repo, [])
    rp_mod.list_changed_relative_paths(repo, [])
    status_cmds = [c for c in seen_cmds if "status" in c]
    assert len(status_cmds) >= 2
    assert all("--no-optional-locks" in c for c in status_cmds)
