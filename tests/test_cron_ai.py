import threading
from datetime import datetime, timezone, timedelta
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from mt_pipeline.config import DEFAULT_CRON_EXEC_TOOLS, StageEngineConfig
from mt_pipeline.cron_admin import CronAdmin, parse_crontab, text_hash
from mt_pipeline.cron_ai import (
    CronAiAssistant,
    build_cron_ai_router,
    check_target_file,
    referenced_scripts,
)

FIXED_NOW = datetime(2026, 12, 16, 10, 0, 0, tzinfo=timezone(timedelta(hours=8)))


class FakeBackend:
    def __init__(self, text):
        self.text = text
        self.writes = []

    def read(self):
        return self.text

    def write(self, text):
        self.writes.append(text)
        self.text = text


@pytest.fixture
def env(tmp_path):
    home = tmp_path / "home"
    (home / "bin").mkdir(parents=True)
    script = home / "bin" / "job.sh"
    script.write_text("#!/bin/bash\necho hello\n", encoding="utf-8")
    helper = home / "bin" / "helper.py"
    helper.write_text("print('x')\n", encoding="utf-8")
    elf = home / "bin" / "fakebin"
    elf.write_bytes(b"\x7fELF\x02\x01\x01\x00")
    text = (
        "SHELL=/bin/bash\n"
        f"HOME={home}\n"
        "\n"
        "# 测试任务\n"
        f"0 1 * * * /usr/bin/timeout 60s {home}/bin/fakebin $HOME/bin/job.sh >> $HOME/job.log 2>&1\n"
        "# 别的任务\n"
        "*/30 * * * * echo other\n"
    )
    backend = FakeBackend(text)
    admin = CronAdmin(
        backend=backend,
        backup_dir=tmp_path / "backups",
        run_log_dir=tmp_path / "runs",
        clock=lambda: FIXED_NOW,
    )
    line = next(ln.idx for ln in parse_crontab(text) if "job.sh" in ln.raw)
    return {
        "tmp": tmp_path, "home": home, "script": script, "helper": helper, "text": text,
        "backend": backend, "admin": admin, "line": line,
    }


def make_ai(env, analyze_runner=None, exec_runner=None, exec_engine=None):
    return CronAiAssistant(
        admin=env["admin"],
        run_root=env["tmp"] / "ai-runs",
        analyze_engine=StageEngineConfig(engine="mock", readonly=True),
        exec_engine=exec_engine or StageEngineConfig(engine="mock", readonly=False),
        analyze_runner=analyze_runner,
        exec_runner=exec_runner,
    )


def test_referenced_scripts_and_target_checks(env):
    home = str(env["home"])
    cmd = parse_crontab(env["text"])[env["line"]].command
    assert referenced_scripts(cmd, home) == [str(env["script"].resolve())]
    assert check_target_file("$HOME/bin/job.sh", home)[1] == ""
    assert "不存在" in check_target_file("$HOME/bin/nope.sh", home)[1]
    assert "文本" in check_target_file("$HOME/bin/fakebin", home)[1]
    outside = env["tmp"] / "outside.sh"
    outside.write_text("x\n", encoding="utf-8")
    assert "HOME" in check_target_file(str(outside), home)[1]


def test_analyze_merges_files_and_passes_context(env):
    seen = {}

    def fake(engine_cfg, prompt, cwd, add_dirs):
        seen.update(prompt=prompt, add_dirs=add_dirs)
        return (
            "## 需求理解\n改成每天 2 点\n\n```files\n"
            f"{env['helper']}\n/etc/passwd\n```\n"
        )

    ai = make_ai(env, analyze_runner=fake)
    r = ai.analyze(text_hash(env["text"]), env["line"], "改成每天 2 点")
    assert "改成每天 2 点" in seen["prompt"] and env["text"] in seen["prompt"]
    assert seen["add_dirs"] == [env["script"].resolve().parent]
    assert r["files"] == [str(env["script"].resolve()), str(env["helper"].resolve())]
    assert any("/etc/passwd" in w for w in r["warnings"])
    assert "```files" not in r["plan"] and "需求理解" in r["plan"]
    assert env["backend"].writes == []


def _editing_runner(env, *, bad_crontab=False, extra_file=False):
    def run(engine_cfg, prompt, cwd, add_dirs, on_line, log_path):
        on_line("[工具] Edit crontab.txt")
        work = Path(cwd) / "crontab.txt"
        text = work.read_text(encoding="utf-8")
        new = text.replace("0 1 * * * /usr/bin/timeout", "0 2 * * * /usr/bin/timeout")
        if bad_crontab:
            new += "this is not cron\n"
        work.write_text(new, encoding="utf-8")
        env["script"].write_text("#!/bin/bash\necho changed\n", encoding="utf-8")
        if extra_file:
            (env["home"] / "bin" / "sneaky.sh").write_text("x\n", encoding="utf-8")
        return 0, "## 改动内容\n改了调度\n## 自测结果\nbash -n → OK\n## 需要你手动验证\n无\n"
    return run


def test_execute_applies_crontab_with_backup_and_rollback(env):
    ai = make_ai(env, exec_runner=_editing_runner(env))
    job = ai.execute(text_hash(env["text"]), env["line"], "改成 2 点", "按计划改", [str(env["script"])])
    assert job["status"] == "running"
    ai.join(job["id"])
    job = ai.get_job(job["id"])
    assert job["status"] == "succeeded", job
    assert job["crontab"]["applied"] and "+0 2 * * *" in job["crontab"]["diff"]
    assert "0 2 * * *" in env["backend"].text
    assert job["file_diffs"][0]["changed"] and "+echo changed" in job["file_diffs"][0]["diff"]
    assert "bash -n" in job["report"]
    assert any("Edit crontab.txt" in x for x in job["log_lines"])
    run_dir = Path(job["run_dir"])
    assert (run_dir / "backup" / "crontab.txt").read_text(encoding="utf-8") == env["text"]
    assert list((env["tmp"] / "backups").glob("*.txt"))  # CronAdmin.apply 的备份

    rb = ai.rollback(job["id"])
    assert rb["status"] == "rolled_back" and rb["rollback"]["crontab"]
    assert env["backend"].text == env["text"]
    assert env["script"].read_text(encoding="utf-8") == "#!/bin/bash\necho hello\n"
    with pytest.raises(ValueError):
        ai.rollback(job["id"])


def test_execute_invalid_crontab_not_applied_and_extra_files_reported(env):
    ai = make_ai(env, exec_runner=_editing_runner(env, bad_crontab=True, extra_file=True))
    job = ai.execute(text_hash(env["text"]), env["line"], "x", "计划", [str(env["script"])])
    ai.join(job["id"])
    job = ai.get_job(job["id"])
    assert job["status"] == "failed"
    assert not job["crontab"]["applied"] and "无法识别" in job["crontab"]["error"]
    assert env["backend"].writes == []
    assert any("sneaky.sh" in x for x in job["extra_changes"])
    ai.rollback(job["id"])
    assert env["script"].read_text(encoding="utf-8") == "#!/bin/bash\necho hello\n"


def test_execute_rejects_bad_files_and_concurrent_runs(env):
    from mt_pipeline.cron_admin import CronConflictError

    gate = threading.Event()

    def slow(engine_cfg, prompt, cwd, add_dirs, on_line, log_path):
        gate.wait(5)
        return 0, "ok"

    ai = make_ai(env, exec_runner=slow)
    h = text_hash(env["text"])
    with pytest.raises(ValueError):
        ai.execute(h, env["line"], "x", "计划", ["/etc/passwd"])
    job = ai.execute(h, env["line"], "x", "计划", [])
    with pytest.raises(CronConflictError):
        ai.execute(h, env["line"], "x", "计划", [])
    gate.set()
    ai.join(job["id"])
    assert ai.get_job(job["id"])["status"] == "succeeded"
    assert ai.get_job(job["id"])["crontab"]["changed"] is False


def test_exec_prompt_restricts_scope(env):
    seen = {}

    def capture(engine_cfg, prompt, cwd, add_dirs, on_line, log_path):
        seen.update(prompt=prompt, add_dirs=add_dirs)
        return 0, "ok"

    ai = make_ai(env, exec_runner=capture)
    job = ai.execute(text_hash(env["text"]), env["line"], "需求A", "计划B", [str(env["script"])])
    ai.join(job["id"])
    p = seen["prompt"]
    assert "需求A" in p and "计划B" in p and str(env["script"].resolve()) in p
    assert "不得新建文件" in p and "不要运行 crontab 命令" in p
    assert seen["add_dirs"] == [env["script"].resolve().parent]


def test_empty_allowed_tools_fall_back_to_whitelist(env):
    ai = make_ai(env, exec_engine=StageEngineConfig(engine="claude", readonly=False))
    assert ai.exec_engine.allowed_tools == DEFAULT_CRON_EXEC_TOOLS
    assert ai.analyze_engine.allowed_tools == "Read,Grep,Glob"


def test_api_flow(env):
    ai = make_ai(env, exec_runner=_editing_runner(env))
    app = FastAPI()
    app.include_router(build_cron_ai_router(ai))
    c = TestClient(app)
    h = text_hash(env["text"])
    assert c.get("/api/cron/ai").json()["exec"]["engine"] == "mock"
    an = c.post("/api/cron/ai/analyze", json={"base_hash": h, "line": env["line"], "request": "改"}).json()
    assert an["files"] == [str(env["script"].resolve())]
    assert c.post("/api/cron/ai/analyze", json={"base_hash": "stale", "line": env["line"], "request": "改"}).status_code == 409
    job = c.post("/api/cron/ai/execute", json={
        "base_hash": h, "line": env["line"], "request": "改", "plan": an["plan"] or "计划", "files": an["files"],
    }).json()
    ai.join(job["id"])
    got = c.get(f"/api/cron/ai/jobs/{job['id']}").json()
    assert got["status"] == "succeeded" and "backup_manifest" not in got
    assert c.get("/api/cron/ai").json()["jobs"][0]["id"] == job["id"]
    assert c.post(f"/api/cron/ai/jobs/{job['id']}/rollback").json()["status"] == "rolled_back"
    assert c.get("/api/cron/ai/jobs/..%2Fetc").status_code in (400, 404)


def test_extra_allowed_roots(env, tmp_path):
    other = tmp_path / "agent"
    other.mkdir()
    f = other / "collect.py"
    f.write_text("print(1)\n", encoding="utf-8")
    home = str(env["home"])
    assert check_target_file(str(f), home)[1]
    assert check_target_file(str(f), home, (str(other),))[1] == ""
    assert referenced_scripts(f"python3 {f}", home, (str(other),)) == [str(f.resolve())]
