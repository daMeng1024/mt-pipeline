"""正式交付确认 dev MR 后，分别查重公共测试执行器和 mttest。"""
from __future__ import annotations

import re
import threading
from urllib.parse import quote

from mt_pipeline.master_release import GitLabReleaseClient
from mt_pipeline.multi_repo import get_task_bound_repos, parse_mr_urls_from_deliver_output
from mt_pipeline.release_deployment import verify_job_diff
from mt_pipeline.sql_risk import _extract_non_sql_todos, _split_zentao_bracket_sections, make_ep_mysql_query_runner
from mt_pipeline.xxl_job import TEST_EXECUTORS, FollowupError, XxlAdmin, parse_job

# 两个测试执行器共用一个调度中心账号。串行登录，并避免并行交付同时查空后重复创建。
_test_lock = threading.Lock()


def _verify_dev(config, task, output, spec):
    mc = config.master_release
    project = mc.project_key_to_gitlab["trade_cloud"]
    prefix = f"{mc.gitlab_hostname}/{project}/-/merge_requests/"
    cloud_output = "\n".join(line for line in output.splitlines() if prefix in line)
    dev_url, _ = parse_mr_urls_from_deliver_output(cloud_output)
    match = re.fullmatch(r"https?://" + re.escape(prefix) + r"(\d+)", dev_url)
    branches = {repo["branch_name"] for repo in get_task_bound_repos(task)
                if repo["project"] == "trade_cloud" and repo["branch_name"]}
    if not match or len(branches) != 1:
        raise FollowupError("未能从本次交付确认 trade_cloud 的 dev MR 和分支，未新建任务")
    gl = GitLabReleaseClient(config, hostname=mc.gitlab_hostname, verify_ssl=mc.gitlab_verify_ssl)
    diff = gl.api("GET", f"projects/{quote(project, safe='')}/merge_requests/{match[1]}/changes")
    if (diff.get("target_branch") != "dev" or diff.get("source_branch") not in branches
            or diff.get("state") not in ("opened", "merged") or diff.get("overflow")):
        raise FollowupError("dev MR 分支、状态或变更范围未核实，未新建任务")
    verify_job_diff(spec, diff.get("changes", []), "dev")


def _reason(exc):
    return str(exc) if isinstance(exc, FollowupError) else f"请核对调度配置（{type(exc).__name__}）"


def ensure_test_jobs(config, spec):
    query = make_ep_mysql_query_runner()
    lines = []
    with _test_lock:
        for target in TEST_EXECUTORS:
            label = spec["executor"] if target == "test" else target
            try:
                api = XxlAdmin(config, target, spec, query)
                existing = api.find_existing_id()
                if existing is not None:
                    lines.append(f"{label} #{existing} 已存在，保留原配置")
                else:
                    job = api.create_paused()
                    lines.append(f"{label} #{job['id']} 已新建并暂停，群告警和邮件已核对")
            except Exception as exc:
                lines.append(f"{label} 待核对 · {_reason(exc)}")
    return lines


def delivery_job_summary(config, task, workspace, output):
    """调度配置失败不重跑已经成功的提交、推送和禅道写回。"""
    if not config.master_release.enabled:
        return ""
    try:
        note = workspace.read_text(workspace.zentao_note_path)
        spec = parse_job(_extract_non_sql_todos(_split_zentao_bracket_sections(note)))
        if not spec:
            return ""
        if spec.get("blocked"):
            raise FollowupError(spec["blocked"])
        if not spec["time"] or not spec["name"]:
            raise FollowupError("任务名称或每日执行时间待确认，未新建任务")
        _verify_dev(config, task, output, spec)
        lines = ensure_test_jobs(config, spec)
        return "\n".join([f"测试 XXL-JOB · {spec['handler']}", *lines])
    except Exception as exc:
        return f"测试 XXL-JOB 待核对 · {_reason(exc)}"
