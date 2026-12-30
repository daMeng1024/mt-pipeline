"""从 WSL2 调用 Windows 打印插件。安装目录仅提供启动器和 JRE。"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import shlex
import shutil
import subprocess

PROJECT = "epean_trade_print"
POWERSHELL = "/mnt/c/Windows/System32/WindowsPowerShell/v1.0/powershell.exe"
TEMP_ROOT = Path("/mnt/c/Temp")

# 插件会接管旧进程，还会扫描、上传和删除固定目录的录像。启动前在 Windows 端重新核实，
# 不能只凭历史预检或端口空闲放行。只允许接管本轮同一路径的副本。
_PROBE = r"""
$ErrorActionPreference = 'Stop'
$exe = Join-Path $dir 'epeanPrint.exe'
$apps = @(Get-CimInstance Win32_Process -Filter "Name='epeanPrint.exe' OR Name='java.exe' OR Name='javaw.exe' OR Name='PDDPrintClient.exe'" |
    Where-Object { $_.Name -notin @('java.exe','javaw.exe') -or !$_.CommandLine -or
        $_.CommandLine -match 'epeanPrint\.jar|com\.epean\.print\.TimeServer' })
$own = @($apps | Where-Object { $_.ExecutablePath -eq $exe } | ForEach-Object { $_.ProcessId })
$listeners = @(Get-CimInstance -Namespace root/StandardCimv2 -ClassName MSFT_NetTCPConnection -Filter 'LocalPort=9898 AND State=2' |
    ForEach-Object { $_.OwningProcess })
$blocks = @()
if (@($apps | Where-Object { $_.ExecutablePath -ne $exe }).Count) { $blocks += 'other_plugin_or_unknown_java' }
if (@($listeners | Where-Object { $_ -notin $own }).Count) { $blocks += 'port_9898_in_use' }
if (Test-Path -LiteralPath 'C:\videos') {
    $v = Get-Item -Force -LiteralPath 'C:\videos'
    if (!$v.PSIsContainer -or ($v.Attributes -band [IO.FileAttributes]::ReparsePoint) -or
        (Get-ChildItem -Force -LiteralPath $v.FullName | Select-Object -First 1)) { $blocks += 'shared_videos_not_empty_or_unsafe' }
}
$session = (Get-Process -Id $PID).SessionId
if (!(Get-Process explorer -ErrorAction SilentlyContinue | Where-Object { $_.SessionId -eq $session })) { $blocks += 'no_desktop_session' }
$result = [ordered]@{ session=$session; test_pids=$own; listeners_9898=$listeners; blockers=$blocks }
"""
_DEVICES = r"""
try { $result.cameras = @(Get-CimInstance Win32_PnPEntity -Filter "PNPClass='Camera' OR PNPClass='Image'" |
    Where-Object { $_.Status -eq 'OK' }).Count } catch { $result.cameras = $null }
try { $result.printers = @(Get-CimInstance Win32_Printer).Count } catch { $result.printers = $null }
"""
_START = r"""
if (!$blocks.Count) {
    $env:JAVA_TOOL_OPTIONS = $options
    Remove-Item Env:_JAVA_OPTIONS -ErrorAction SilentlyContinue
    $p = Start-Process -FilePath $exe -WorkingDirectory $dir -PassThru
    $result.started_pid = $p.Id
}
"""
_STOP = r"""
$result.stopped_pids = @()
foreach ($idToStop in $own) {
    $p = Get-Process -Id $idToStop -ErrorAction SilentlyContinue
    if (!$p) { continue }
    # 先持有进程句柄，再复核路径和桌面会话，防止 PID 已被其他程序复用。
    $null = $p.Handle
    if ($p.Path -ne $exe -or $p.SessionId -ne $session) { throw 'Unexpected test process' }
    $p.Kill()
    if (!$p.WaitForExit(5000)) { throw 'Test process still running' }
    $result.stopped_pids += $idToStop
}
"""


def windows(run: str, options: str = "", *, stop: bool = False) -> dict:
    if not re.fullmatch(r"mt-print-[0-9a-f]{16}", run):
        raise ValueError("测试目录编号不合法")
    script = rf"$dir = 'C:\Temp\{run}'" + "\n" + _PROBE
    if stop:
        script += _STOP
    elif options:
        script += "$options = '" + options.replace("'", "''") + "'\n" + _START
    else:
        script += _DEVICES
    script += "\n$result | ConvertTo-Json -Compress"
    try:
        proc = subprocess.run(
            [POWERSHELL, "-NoLogo", "-NoProfile", "-NonInteractive", "-Command", script],
            capture_output=True, timeout=30, check=True, cwd=Path(POWERSHELL).parent,
        )
        return json.loads(proc.stdout)
    except subprocess.TimeoutExpired:
        return {"blockers": ["Windows 调用超时，重试前先查进程"]}
    except (OSError, subprocess.CalledProcessError, ValueError) as exc:
        return {"blockers": [f"Windows PowerShell/CIM 调用失败 ({type(exc).__name__})"]}


def probe(template: Path | None, run: str) -> dict:
    result = windows(run)
    if not template or not all((template / f).is_file() for f in ("epeanPrint.exe", "jre/bin/java.exe")):
        result["blockers"].append("缺少 windows_print_template 启动器或配套 JRE")
    return result


def prepare(template: Path, repo: Path, dest: Path, ftp_port: int) -> None:
    target = repo / "target"
    jar = target / "epeanPrint.jar"
    built = jar.stat().st_mtime_ns
    if any(p.stat().st_mtime_ns > built for p in [repo / "pom.xml", *(repo / "src/main").rglob("*")] if p.is_file()):
        raise ValueError("本轮源码比 jar 新，请重新 package")
    dest.mkdir(parents=True)
    # 安装目录可能有真实 FTP 凭据、历史录像状态和旧版业务包。
    shutil.copyfile(template / "epeanPrint.exe", dest / "epeanPrint.exe")
    # 不继承 Windows JRE 的只读属性，否则 WSL 无法清理测试副本。
    shutil.copytree(template / "jre", dest / "jre", copy_function=shutil.copyfile)
    shutil.copyfile(jar, dest / jar.name)
    for name in ("epeanPrint_lib", "jsper"):
        shutil.copytree(target / name, dest / name, copy_function=shutil.copyfile)
    (dest / "version").mkdir()
    shutil.copyfile(repo / "version/version.txt", dest / "version/version.txt")
    (dest / "config").mkdir()
    # 这四项任一为空或用户名为 user 时插件会回填线上地址。
    (dest / "config/epeanPrint.properties").write_text(
        f"video.ftp.hostname=127.0.0.1\nvideo.ftp.port={ftp_port}\n"
        f"video.ftp.username=mt-test\nvideo.ftp.password={secrets.token_hex(16)}\n", encoding="ascii",
    )


def launch(repo: Path, run: str, update_port: int, trust_store: Path | None) -> dict:
    dest = TEMP_ROOT / run
    props = (dest / "config/epeanPrint.properties").read_text(encoding="ascii")
    if not re.fullmatch(r"video\.ftp\.hostname=127\.0\.0\.1\nvideo\.ftp\.port=\d+\n"
                        r"video\.ftp\.username=mt-test\nvideo\.ftp\.password=[a-f0-9]{32}\n", props):
        raise ValueError("测试 FTP 配置变化，拒绝启动")
    jar = dest / "epeanPrint.jar"
    digest = hashlib.sha256(jar.read_bytes()).hexdigest()
    if digest != hashlib.sha256((repo / "target" / jar.name).read_bytes()).hexdigest():
        raise ValueError("测试副本与本轮 jar 不一致")
    # 启动即查远端更新。默认指向本机端口 1，仅在模拟更新时使用本地代理及测试证书。
    options = " ".join(f"-D{p}.proxyHost=127.0.0.1 -D{p}.proxyPort={update_port}" for p in ("http", "https"))
    if trust_store:
        shutil.copyfile(trust_store, dest / "test-truststore")
        options += rf" -Djavax.net.ssl.trustStore=C:\Temp\{run}\test-truststore"
    return dict(windows(run, options), jar_sha256=digest)


def selftest_context(project, repo: Path, evidence: Path) -> str:
    run = "mt-print-" + secrets.token_hex(8)
    template = Path(project.windows_print_template).expanduser() if project and project.windows_print_template else None
    state = probe(template, run)
    report = evidence / f"{run}.json"
    report.write_text(json.dumps(dict(state, run=run), ensure_ascii=False, indent=2), encoding="utf-8")
    cmd = shlex.join(["python3", str(Path(__file__).resolve()), "--run", run, "--repo", str(repo),
                      "--template", str(template or "")])
    java = project.build_env.get("JAVA_HOME") if project else None
    jdk = f"JAVA_HOME={shlex.quote(os.path.expanduser(java))} " if java else ""
    return f"""
## print 自动自测（仅适用于 {repo}，本轮优先于旧会话的 WSL 环境判断）
WSL2 调用 Windows PowerShell 的预检结果见 {report}，{json.dumps(state, ensure_ascii=False)}。
仅对本轮范围内依赖 Windows 的用例执行以下步骤，不接入受管 Java 服务，不因 WSL2 本身判阻塞。
- 先用 `{cmd} probe` 复核。blockers 非空时不得绕过，不关其他进程、不动共享录像。记录具体原因，继续独立用例。
- 在 print 仓库根目录用 JDK 8 执行 `{jdk}mvn -B -ntp -DskipTests package`（不要 install），再执行一次 `{cmd} prepare`。
- 用 `{cmd} launch` 直接启动 Windows epeanPrint.exe。重复启动/接管只用本轮同一副本，目录 {TEMP_ROOT / run}。
  默认 FTP 和更新请求均指向回环端口 1（模拟不可达）。需成功链路时给 prepare 加 --ftp-port 端口，给 launch 加 --update-port 端口 --trust-store 测试信任库路径。
  仅允许 Windows 127.0.0.1 的测试 FTP 和 HTTPS 模拟代理，测试 FTP 从副本配置读取临时凭据，禁止回显。禁止连接线上、直接运行安装目录或使用日常配置。
- 再用 probe 及副本日志核实 PID、9898 监听者和业务结果，保存脱敏证据。启动命令成功不代表用例通过。
- 完成停录、上传并留证后用 `{cmd} stop` 结束本轮测试进程。再用 probe 确认退出，仅清理本轮临时副本，保留证据。
- 设备数仅供参考，实际录像/打印须有对应设备和真实证据。缺设备、无法安全隔离或互操作失败仅阻塞相关用例，不得用模拟冒充真机或冲掉已失败项。
"""


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run", required=True)
    parser.add_argument("--repo", type=Path, required=True)
    parser.add_argument("--template", required=True)
    commands = parser.add_subparsers(dest="action", required=True)
    commands.add_parser("probe")
    commands.add_parser("stop")
    stage = commands.add_parser("prepare")
    stage.add_argument("--ftp-port", dest="port", type=int, default=1)
    start = commands.add_parser("launch")
    start.add_argument("--update-port", dest="port", type=int, default=1)
    start.add_argument("--trust-store", type=Path)
    args = parser.parse_args()
    if not re.fullmatch(r"mt-print-[0-9a-f]{16}", args.run):
        parser.error("非法测试目录")
    if args.action in ("prepare", "launch") and args.port != 1 and not 1024 <= args.port <= 65535:
        parser.error("测试端口必须为 1024 至 65535")
    template = Path(args.template) if args.template else None
    try:
        if args.action == "prepare":
            if template is None:
                parser.error("未配置 windows_print_template")
            prepare(template, args.repo, TEMP_ROOT / args.run, args.port)
            result = {"prepared": args.run}
        elif args.action == "launch":
            result = launch(args.repo, args.run, args.port, args.trust_store)
        elif args.action == "stop":
            result = windows(args.run, stop=True)
        else:
            result = probe(template, args.run)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    print(json.dumps(result, ensure_ascii=False))
    if result.get("blockers"):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
