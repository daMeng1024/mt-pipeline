"""只读确认本次合并后的 Handler 注册。日志检索只连接 ep-log-search 的中转机。"""
from __future__ import annotations

import os
import re
import shlex
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from urllib.parse import quote

SKILLS = Path.home() / ".codex/skills"


def verify_handler(co, state):
    project = co.config.master_release.project_key_to_gitlab.get("trade_cloud")
    changes = []
    for mr in state["mrs"]:
        if mr["project_path"] != project:
            continue
        path = f"projects/{quote(project, safe='')}/merge_requests/{int(mr['mr_iid'])}/changes"
        mr_data = co.gitlab.api("GET", path)
        if mr_data.get("target_branch") == "master":
            changes.extend(mr_data.get("changes", []))
    verify_job_diff(state["spec"], changes, "Master")


def verify_job_diff(spec, changes, target):
    from mt_pipeline.xxl_job import FollowupError

    matches = []
    for change in changes:
        name = change.get("new_path", "")
        if (change.get("deleted_file") or f"/{spec['executor']}/src/main/java/" not in "/" + name
                or not name.endswith(".java")):
            continue
        added = "\n".join(line[1:] for line in change.get("diff", "").splitlines() if line.startswith("+"))
        if re.search(r'^\s*@XxlJob\(\s*(?:value\s*=\s*)?"' + re.escape(spec["handler"]) + r'"', added, re.M):
            matches.append(added)
    if len(matches) != 1:
        raise FollowupError(f"本次 {target} MR 未找到唯一对应的新增 @XxlJob，未创建任务")
    if spec["route"] == "SHARDING_BROADCAST" and not all(
            re.search(rf"\b{method}\s*\(", matches[0]) for method in ("getShardIndex", "getShardTotal")):
        raise FollowupError("未确认代码按分片处理，请核实路由")


def _check_env(env, service, handler, start, end):
    """在隔离的子进程中加载当次只读凭据，避免不同环境相互覆盖。"""
    cmd = ["python3", str(SKILLS / "credential-access/scripts/credential_access.py"), "ensure",
           f"applog.{env}_prod.ssh", "--format", "env", "--skill", "ep-log-search", "--no-auto-login"]
    cred = subprocess.run(cmd, timeout=20, capture_output=True, check=True, text=True)
    for line in cred.stdout.splitlines():
        key, sep, val = line.partition("=")
        if sep and key.startswith("EP_LOG_SEARCH_") and val:
            os.environ[key] = val
    if os.getenv("EP_LOG_SEARCH_SSH_HOST") and os.getenv("EP_LOG_SEARCH_SSH_USERNAME"):
        os.environ.pop("EP_LOG_SEARCH_SSH_TARGET", None)
    sys.path.insert(0, str(SKILLS / "ep-log-search/scripts"))
    import ep_log_search as log

    cfg, _ = log.load_config(None)
    env_name, svc, definition = log.resolve_env_and_service(cfg, {"ep": "亿品", "mx": "梦璇"}[env], service)
    relay = log.SSHRunner(cfg)
    servers, discovery = log.resolve_target_servers(config=cfg, env_name=env_name, service_name=svc,
                                                   service_cfg=definition, runner=relay, server_source="nacos")
    if not servers or set(servers) != set(discovery.get("nacos_servers", [])):
        return False
    prefix = definition["log_dir_name"]
    for server in servers:
        files, err = log.list_candidate_files(runner=relay, directory=log.build_remote_dir(server, prefix),
                                              prefix=prefix, start=start, end=end)
        if err or not files:
            return False
        # 从新到旧查注册行，命中即停，不拉回整份生产日志。
        paths = " ".join(shlex.quote(f["path"]) for f in reversed(files))
        token = shlex.quote("register jobhandler success, name:" + handler + ",")
        cmd = f"LC_ALL=C grep -ahF -m1 -- {token} {paths} | head -1"
        lines = relay.run(cmd, timeout=120).splitlines()
        if not any(start <= ts <= end and re.search(r"register jobhandler success.*?\b" + re.escape(handler) + r"\b",
                                                     line, re.I)
                   for line in lines if (ts := log.parse_timestamp(line, None))):
            return False
    return True


def verify_registration(state, now):
    from mt_pipeline.xxl_job import ENVS, SHANGHAI, FollowupError

    merged = [datetime.fromisoformat(m["merged_at"]).astimezone(SHANGHAI).replace(tzinfo=None, microsecond=0)
              for m in state["mrs"] if m.get("merged_at") and m["project_path"].endswith("/trade_cloud")]
    if not merged:
        raise FollowupError("缺少生产合并时间，暂不开启")

    def registered(env):
        args = [sys.executable, __file__, env, state["spec"]["executor"], state["spec"]["handler"],
                str(max(merged)), str(now)]
        try:
            return subprocess.run(args, timeout=160, capture_output=True).returncode == 0
        except subprocess.TimeoutExpired:
            return False

    with ThreadPoolExecutor(max_workers=2) as pool:
        missing = [e.upper() for e, ok in zip(ENVS, pool.map(registered, ENVS)) if not ok]
    if missing:
        raise FollowupError("/".join(missing) + " 未核实合并后的 Handler 注册，保持暂停，稍后自动重查或人工确认部署后开启")


if __name__ == "__main__":
    try:
        ok = _check_env(*sys.argv[1:4], *(datetime.fromisoformat(t) for t in sys.argv[4:]))
    except Exception:
        ok = False
    sys.exit(0 if ok else 1)
