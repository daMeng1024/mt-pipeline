"""Windows 打印插件入口的隔离、拦截和证据。单测不调用真实 Windows。"""

import json
import os
import subprocess

import pytest

from mt_pipeline import print_windows as win
from mt_pipeline.config import ProjectHarnessConfig


RUN = "mt-print-0123456789abcdef"


@pytest.fixture
def files(tmp_path, monkeypatch):
    monkeypatch.setattr(win, "TEMP_ROOT", tmp_path)
    template, repo = tmp_path / "installed", tmp_path / "repo"
    for base, paths in [
        (template, ["epeanPrint.exe", "jre/bin/java.exe", "epeanPrint.jar", "config/production", "logs/old"]),
        (repo, ["pom.xml", "src/main/Main.java", "version/version.txt", "target/jsper/a",
                "target/epeanPrint_lib/a.jar", "target/epeanPrint.jar"]),
    ]:
        for name in paths:
            f = base / name
            f.parent.mkdir(parents=True, exist_ok=True)
            f.write_text(name)
    return template, repo, tmp_path / RUN


def test_prepare_uses_candidate_and_new_local_settings(files):
    template, repo, dest = files
    win.prepare(template, repo, dest, 2121)
    assert (dest / "epeanPrint.jar").read_text() == "target/epeanPrint.jar"
    assert (dest / "jre/bin/java.exe").exists()
    assert (dest / "epeanPrint_lib/a.jar").exists()
    assert not (dest / "logs").exists() and not (dest / "config/production").exists()
    props = (dest / "config/epeanPrint.properties").read_text()
    assert "hostname=127.0.0.1\nvideo.ftp.port=2121\nvideo.ftp.username=mt-test\n" in props
    with pytest.raises(FileExistsError):
        win.prepare(template, repo, dest, 2121)


def test_stale_or_changed_artifact_and_nonlocal_ftp_are_rejected(files, monkeypatch):
    template, repo, dest = files
    monkeypatch.setattr(win, "windows", lambda *a: pytest.fail("must not start"))
    jar = repo / "target/epeanPrint.jar"
    os.utime(jar, (1, 1))
    with pytest.raises(ValueError, match="package"):
        win.prepare(template, repo, dest, 1)
    assert not dest.exists()
    jar.touch()
    win.prepare(template, repo, dest, 1)
    jar.write_text("new build")
    with pytest.raises(ValueError, match="jar"):
        win.launch(repo, RUN, 1, None)
    (dest / "config/epeanPrint.properties").write_text("video.ftp.hostname=example.org")
    with pytest.raises(ValueError, match="FTP"):
        win.launch(repo, RUN, 1, None)


def test_launch_rechecks_conflicts_and_uses_native_process_only(files, monkeypatch):
    template, repo, dest = files
    win.prepare(template, repo, dest, 1)
    calls = []

    def command(args, **kw):
        calls.append(args)
        assert kw["check"] and kw["timeout"] > 0
        return subprocess.CompletedProcess(args, 0, b'{"blockers":["port_9898_in_use"]}')

    monkeypatch.setattr(subprocess, "run", command)
    assert win.probe(template, RUN)["blockers"]
    assert "Start-Process" not in calls[0][-1]
    result = win.launch(repo, RUN, 1, None)
    assert result["blockers"] == ["port_9898_in_use"] and "started_pid" not in result
    assert calls[1][0] == win.POWERSHELL
    script = calls[1][-1]
    assert script.index("LocalPort=9898") < script.index("if (!$blocks.Count)") < script.index("Start-Process")
    assert "ExecutablePath -eq $exe" in script and "shared_videos_not_empty_or_unsafe" in script
    assert "-Dhttps.proxyHost=127.0.0.1 -Dhttps.proxyPort=1" in script
    assert "Stop-Process" not in script and "password" not in script
    assert str(template) not in script and "C:\\Temp\\" + RUN in script
    win.windows(RUN, stop=True)
    stop = calls[-1][-1]
    assert "Start-Process" not in stop and "foreach ($idToStop in $own)" in stop
    assert stop.index("$p.Handle") < stop.index("$p.Path -ne $exe") < stop.index("$p.Kill()")
    assert "$p.SessionId -ne $session" in stop
    with pytest.raises(ValueError):
        win.windows("../../existing-app")


def test_unavailable_windows_is_evidence_not_a_pass(files, monkeypatch, tmp_path):
    template, repo, dest = files

    def timeout(*a, **kw):
        raise subprocess.TimeoutExpired("powershell.exe", 30)

    monkeypatch.setattr(subprocess, "run", timeout)
    cfg = ProjectHarnessConfig(windows_print_template=str(template), build_env={"JAVA_HOME": "/jdk 8"})
    prompt = win.selftest_context(cfg, repo, tmp_path)
    report, = tmp_path.glob("mt-print-*.json")
    assert "超时" in json.loads(report.read_text())["blockers"][0]
    assert "超时" in prompt and "JAVA_HOME='/jdk 8'" in prompt
    assert "prepare" in prompt and "launch" in prompt and "不因 WSL2 本身判阻塞" in prompt
    assert "windows_print_template" in win.probe(None, RUN)["blockers"][-1]
