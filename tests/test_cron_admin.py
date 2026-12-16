from datetime import datetime, timezone, timedelta
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from mt_pipeline.config import AppConfig, StageEngineConfig
from mt_pipeline.cron_admin import (
    CronAdmin,
    CronOp,
    apply_op,
    build_cron_router,
    extract_log_paths,
    humanize_schedule,
    parse_crontab,
    render_lines,
    text_hash,
    validate_new_text,
)

TZ8 = timezone(timedelta(hours=8))
FIXED_NOW = datetime(2026, 12, 16, 10, 0, 0, tzinfo=TZ8)

# 结构取自真实 crontab：环境变量、空格/无空格注释暂停、`;` 串命令、*/30、$HOME
SAMPLE = """SHELL=/bin/bash
PATH=/home/u/.local/bin:/usr/local/bin:/usr/bin:/bin
HOME=/home/u
TZ=Asia/Shanghai

# STOPPED 用户要求停掉统计
# 0 8 * * * /usr/bin/timeout 300s /home/u/winit/run.sh
# codex: claude daily hi (06:00 +/- 100s)
58 5 * * * /home/u/.local/bin/claude-daily-hi >/dev/null 2>&1; /usr/bin/flock -n /tmp/m.lock /home/u/.local/bin/mem-nightly-notify >/dev/null 2>&1
# 库存巡检，每天 01:00
0 1 * * * /usr/bin/timeout 900s /home/u/monitor/run-daily.sh >> /home/u/state/cron.log 2>&1
# PDA 讯飞装机异常统计
# 【已暂停】日报暂停。
# 恢复方法：去掉下一行行首的 #。
#30 17 * * * /usr/bin/timeout 300s /home/u/pda/run.sh
58 5 * * * $HOME/.local/bin/vibejit-backup >> $HOME/backup/vibejit.log 2>&1
# 上新监控推傻妞
*/30 * * * * /usr/bin/timeout 300s /home/u/venv/bin/python -X utf8 /home/u/monitor/watch.py >> /home/u/state/watch.log 2>&1
this line is garbage
"""


def line_of(text, needle):
    for ln in parse_crontab(text):
        if needle in ln.raw and ln.kind == "job":
            return ln.idx
    raise AssertionError(needle)


class FakeBackend:
    def __init__(self, text):
        self.text = text
        self.writes = []

    def read(self):
        return self.text

    def write(self, text):
        self.writes.append(text)
        self.text = text


class FakeProc:
    pid = 4321

    def poll(self):
        return None


def make_admin(tmp_path, text=SAMPLE, ai_runner=None, spawn=None):
    backend = FakeBackend(text)
    admin = CronAdmin(
        backend=backend,
        backup_dir=tmp_path / "backups",
        run_log_dir=tmp_path / "runs",
        ai_engine=StageEngineConfig(engine="mock"),
        ai_runner=ai_runner,
        clock=lambda: FIXED_NOW,
        spawn=spawn,
    )
    return admin, backend


def test_round_trip_preserves_every_byte():
    lines = parse_crontab(SAMPLE)
    assert render_lines([ln.raw for ln in lines]) == SAMPLE
    kinds = {ln.raw: ln.kind for ln in lines}
    assert kinds["SHELL=/bin/bash"] == "env"
    assert kinds["# STOPPED 用户要求停掉统计"] == "comment"
    assert kinds["# 恢复方法：去掉下一行行首的 #。"] == "comment"
    assert kinds["this line is garbage"] == "unknown"


def test_paused_detection_with_and_without_space():
    jobs = {ln.raw: ln for ln in parse_crontab(SAMPLE) if ln.kind == "job"}
    assert jobs["# 0 8 * * * /usr/bin/timeout 300s /home/u/winit/run.sh"].paused
    xf = jobs["#30 17 * * * /usr/bin/timeout 300s /home/u/pda/run.sh"]
    assert xf.paused and xf.schedule == "30 17 * * *"
    assert sum(1 for j in jobs.values() if not j.paused) == 4


def test_semicolon_command_kept_whole_and_log_extraction():
    ln = parse_crontab(SAMPLE)[line_of(SAMPLE, "claude-daily-hi")]
    assert "mem-nightly-notify" in ln.command
    assert extract_log_paths(ln.command, "/home/u") == []
    assert extract_log_paths("x >> $HOME/a.log 2>&1", "/home/u") == ["/home/u/a.log"]
    assert extract_log_paths("x >>/tmp/b.log 2>>~/err.log", "/home/u") == ["/tmp/b.log", "/home/u/err.log"]


@pytest.mark.parametrize(
    "expr,text",
    [
        ("58 5 * * *", "每天 05:58"),
        ("*/30 * * * *", "每 30 分钟"),
        ("0 9,18 * * *", "每天 09:00、18:00"),
        ("0 9 * * 1-5", "每周一至周五 09:00"),
        ("15 * * * *", "每小时第 15 分"),
        ("0 3 1 * *", "每月 1 日 03:00"),
        ("@daily", "每天 00:00"),
        ("0 3 1 * 1", "自定义：0 3 1 * 1"),
    ],
)
def test_humanize_schedule(expr, text):
    assert humanize_schedule(expr) == text


def test_pause_resume_update_add_delete():
    i = line_of(SAMPLE, "run-daily.sh")
    paused = apply_op(SAMPLE, CronOp(op="pause", line=i))
    assert paused.split("\n")[i].startswith("# 0 1 * * *")
    assert parse_crontab(paused)[i].paused
    resumed = apply_op(paused, CronOp(op="resume", line=i))
    assert resumed == SAMPLE

    j = line_of(SAMPLE, "pda/run.sh")
    assert apply_op(SAMPLE, CronOp(op="resume", line=j)).split("\n")[j].startswith("30 17 * * *")

    upd = apply_op(SAMPLE, CronOp(op="update", line=i, schedule="30 2 * * *", title="库存巡检，每天 02:30"))
    rows = upd.split("\n")
    assert rows[i] == "30 2 * * * /usr/bin/timeout 900s /home/u/monitor/run-daily.sh >> /home/u/state/cron.log 2>&1"
    assert rows[i - 1] == "# 库存巡检，每天 02:30"
    assert len(rows) == len(SAMPLE.split("\n"))

    added = apply_op(SAMPLE, CronOp(op="add", schedule="0 7 * * *", command="echo hi", title="新任务"))
    assert added.endswith("# 新任务\n0 7 * * * echo hi\n")

    deleted = apply_op(SAMPLE, CronOp(op="delete", line=j))
    assert "pda/run.sh" not in deleted and "PDA 讯飞装机异常统计" not in deleted
    assert "# 库存巡检，每天 01:00" in deleted


def test_invalid_ops_rejected():
    with pytest.raises(ValueError):
        apply_op(SAMPLE, CronOp(op="pause", line=0))  # 环境变量行
    with pytest.raises(ValueError):
        apply_op(SAMPLE, CronOp(op="add", schedule="99 * * * *", command="x"))
    with pytest.raises(ValueError):
        apply_op(SAMPLE, CronOp(op="add", schedule="0 1 * * *", command="a\nb"))
    i = line_of(SAMPLE, "pda/run.sh")
    with pytest.raises(ValueError):
        apply_op(SAMPLE, CronOp(op="pause", line=i))


def test_validate_allows_existing_unknown_but_not_new():
    assert validate_new_text(SAMPLE, SAMPLE) == []
    errs = validate_new_text(SAMPLE + "another bad line\n", SAMPLE)
    assert len(errs) == 1 and "another bad line" in errs[0]


def test_snapshot_describes_jobs(tmp_path):
    log = tmp_path / "x.log"
    log.write_text("a\nb\nc\nd\n", encoding="utf-8")
    text = SAMPLE.replace("/home/u/state/cron.log", str(log))
    admin, _ = make_admin(tmp_path, text)
    snap = admin.snapshot()
    assert snap["hash"] == text_hash(text)
    jobs = {j["title"]: j for j in snap["jobs"]}
    daily = jobs["库存巡检，每天 01:00"]
    assert daily["next_run"] == "2026-12-17 01:00"
    assert daily["logs"][0]["tail"] == ["b", "c", "d"]
    xf = jobs["PDA 讯飞装机异常统计"]
    assert xf["paused"] and xf["next_run"] is None
    assert xf["notes"] == ["【已暂停】日报暂停。", "恢复方法：去掉下一行行首的 #。"]
    assert jobs["上新监控推傻妞"]["next_run"] == "2026-12-16 10:30"
    assert any("推送" in h for h in jobs["上新监控推傻妞"]["side_effects"])
    vib = [j for j in snap["jobs"] if "vibejit" in j["command"]][0]
    assert vib["title"] == "vibejit-backup" and vib["logs"][0]["path"] == "/home/u/backup/vibejit.log"


def make_client(admin):
    app = FastAPI()
    app.include_router(build_cron_router(admin))
    return TestClient(app)


def test_api_preview_apply_with_backup_and_conflict(tmp_path):
    admin, backend = make_admin(tmp_path)
    client = make_client(admin)
    h = client.get("/api/cron").json()["hash"]
    i = line_of(SAMPLE, "run-daily.sh")

    pv = client.post("/api/cron/preview", json={"base_hash": h, "op": {"op": "pause", "line": i}}).json()
    assert pv["changed"] and "+# 0 1 * * *" in pv["diff"] and pv["errors"] == []
    assert backend.writes == []  # 预览不写

    r = client.post("/api/cron/apply", json={"base_hash": h, "new_text": pv["new_text"]})
    assert r.status_code == 200, r.text
    backups = list((tmp_path / "backups").glob("*.txt"))
    assert len(backups) == 1 and backups[0].read_text(encoding="utf-8") == SAMPLE
    assert backend.text == pv["new_text"]

    # 旧 hash 再写 → 409，不覆盖
    r2 = client.post("/api/cron/apply", json={"base_hash": h, "new_text": SAMPLE})
    assert r2.status_code == 409
    assert len(backend.writes) == 1


def test_api_apply_rejects_new_garbage_and_noop(tmp_path):
    admin, backend = make_admin(tmp_path)
    client = make_client(admin)
    h = text_hash(SAMPLE)
    assert client.post("/api/cron/apply", json={"base_hash": h, "new_text": SAMPLE + "oops\n"}).status_code == 400
    assert client.post("/api/cron/apply", json={"base_hash": h, "new_text": SAMPLE}).status_code == 400
    assert backend.writes == []


def test_api_run_now_uses_crontab_env_and_detaches(tmp_path):
    calls = []

    def spawn(cmd, **kw):
        calls.append((cmd, kw))
        return FakeProc()

    admin, backend = make_admin(tmp_path, spawn=spawn)
    client = make_client(admin)
    i = line_of(SAMPLE, "watch.py")
    r = client.post("/api/cron/run", json={"base_hash": text_hash(SAMPLE), "line": i}).json()
    assert r["pid"] == 4321 and r["running"]
    cmd, kw = calls[0]
    assert cmd[0] == "/bin/bash" and cmd[1] == "-c" and "watch.py" in cmd[2]
    assert kw["env"]["TZ"] == "Asia/Shanghai" and kw["env"]["HOME"] == "/home/u"
    assert kw["start_new_session"] is True
    assert backend.writes == []
    # 非任务行拒绝
    assert client.post("/api/cron/run", json={"base_hash": text_hash(SAMPLE), "line": 0}).status_code == 400
    # 日志接口带上手动执行记录
    lg = client.get("/api/cron/log", params={"line": i, "base_hash": text_hash(SAMPLE)}).json()
    assert lg["manual_run"]["pid"] == 4321 and "watch.py" in "".join(lg["manual_run"]["lines"])


def test_api_ai_suggest_returns_diff_without_writing(tmp_path):
    seen = {}

    def fake_ai(engine_cfg, prompt, cwd):
        seen["prompt"] = prompt
        new = SAMPLE.replace("*/30 * * * *", "0 * * * *")
        return "把上新监控改成每小时一次。\n\n```crontab\n" + new + "```\n"

    admin, backend = make_admin(tmp_path, ai_runner=fake_ai)
    client = make_client(admin)
    r = client.post("/api/cron/ai-suggest", json={"base_hash": text_hash(SAMPLE), "prompt": "上新监控改成每小时"}).json()
    assert "上新监控改成每小时" in seen["prompt"] and SAMPLE in seen["prompt"]
    assert r["explanation"] == "把上新监控改成每小时一次。"
    assert "+0 * * * *" in r["diff"] and r["errors"] == []
    assert backend.writes == []


def test_api_ai_suggest_mock_engine_and_bad_output(tmp_path):
    admin, _ = make_admin(tmp_path)  # 默认 runner + mock 引擎：原样返回
    client = make_client(admin)
    r = client.post("/api/cron/ai-suggest", json={"base_hash": text_hash(SAMPLE), "prompt": "看看"}).json()
    assert r["changed"] is False

    admin2, _ = make_admin(tmp_path, ai_runner=lambda *a: "我不知道")
    r2 = make_client(admin2).post("/api/cron/ai-suggest", json={"base_hash": text_hash(SAMPLE), "prompt": "x"})
    assert r2.status_code == 502


def test_config_defaults():
    cfg = AppConfig()
    assert cfg.cron_admin.enabled
    assert cfg.cron_admin.ai.engine == "claude" and cfg.cron_admin.ai.effort == "low"
    assert cfg.cron_admin.ai.readonly
