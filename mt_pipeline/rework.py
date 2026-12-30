"""审批时固定验收场景，返工时只比较本轮实际改动。快照正文仅在编码期间驻留内存。"""
from __future__ import annotations

import difflib
import hashlib
import json
import re
import subprocess
from dataclasses import dataclass
from pathlib import Path
from stat import S_IMODE

from mt_pipeline.multi_repo import get_task_bound_repos
from mt_pipeline.repo_pool import _is_ignored_untracked
from mt_pipeline.stage_results import business_items


def plan_cases(plan: str, *, rows: dict[str, int] | None = None) -> list[dict]:
    """提取方案自测表中的稳定编号。兼容旧方案的无编号三列表。"""
    cases = []
    active = False
    level = 0
    for index, line in enumerate(plan.splitlines()):
        heading = re.match(r"^(#+)\s+", line)
        if heading and (not active or len(heading[1]) <= level):
            active = bool(re.search(r"自测(?:验证)?清单|验收场景|自测方案", line))
            level = len(heading[1])
        if not active or not line.strip().startswith("|"):
            continue
        cells = [c.strip().replace(r"\|", "|") for c in re.split(r"(?<!\\)\|", line.strip().strip("|"))]
        cells[0] = cells[0].strip("*` ")
        if len(cells) < 3 or re.fullmatch(r"[:\- ]+|编号|序号|验证点|场景|检查点", cells[0]):
            continue
        if re.fullmatch(r"[1-9]\d*\.\d+", cells[0]):
            key, scenario, *title = cells
        elif re.match(r"^\d+\.", cells[0]):
            raise ValueError(f"自测清单编号 {cells[0]} 无效，请使用 1.1、2.1 等业务编号")
        else:
            key, scenario, title = f"{len(cases)+1}.1", cells[0], cells[1:]
        if not scenario or not any(title):
            raise ValueError(f"自测清单 {key} 缺少场景或预期")
        if any(c["id"] == key for c in cases):
            raise ValueError(f"方案自测清单编号重复 {key}，请在方案中更正")
        if rows is not None:
            rows[key] = index
        cases.append({"id": key, "scenario": scenario, "title": " | ".join(title)})
    return cases


def _external_api_marks(plan: str) -> list[tuple[str, list[str]]]:
    """每处「⚠️ 涉及外部 API：说明」标记的说明文字和紧跟的范围列表。写明不涉及的不算。"""
    marks = []
    lines = plan.splitlines()
    for index, line in enumerate(lines):
        match = re.search(r"⚠\ufe0f?[\s*]*涉及外部\s*(?:三方\s*)?API[\s*]*[：:]?[\s*]*(.*)", line, re.I)
        if match and not re.match(r"(?:无|没有|不涉及)(?:[。，,；;\s]|$)", match[1]):
            marks.append((match[1].replace("*", "").strip()[:200], _listed_scope(line, lines[index + 1:])))
    return marks


def _listed_scope(mark: str, following: list[str]) -> list[str]:
    """属于该标记的范围列表。标记以冒号结尾时允许隔空行，否则必须紧挨着。

    隔开的列表常写造数步骤或“不在白名单内”的内容，当成范围会放宽授权。
    标记本身是列表项时只认缩进更深的子项。
    """
    bullet = r"(\s*)(?:[-*+]|\d+[.、)])\s+(.*)"
    own = re.match(bullet, mark)
    if not mark.rstrip(" *").endswith(("：", ":")) and following and not following[0].strip():
        return []
    items = []
    for line in following:
        item = re.match(bullet, line)
        if item and "涉及外部" not in item[2] and (not own or len(item[1]) > len(own[1])):
            items.append(item[2].strip().rstrip("。；")[:200])
        elif line.strip():
            break
    return items


def external_api_notes(plan: str) -> list[str]:
    """待授权的外部调用，供批准时逐条提示。"""
    return [
        # 说明文字常以“范围：”结尾，直接接列表，不再加分号
        ("；".join(filter(None, [text, *scope])).replace("：；", "："))[:800] or "方案未写明范围"
        for text, scope in _external_api_marks(plan)
    ]


def external_api_scope(plan: str) -> str:
    """授权框的预填内容，只取范围列表。说明文字可能写的是风险或禁止项，不能当成授权范围。"""
    items = [item for _, scope in _external_api_marks(plan) for item in scope]
    return "；".join(dict.fromkeys(items))[:800]


def append_cases(cases: list[dict], progress: dict | None) -> list[dict]:
    known = {c["id"] for c in cases}
    additions = []
    for item in business_items(progress):
        if item["id"] in known:
            continue
        known.add(item["id"])
        additions.append({"id": item["id"], "scenario": item.get("scenario", ""),
                          "title": item.get("title", ""), "added": bool(cases)})
    return cases + additions


def selected_cases(task: dict) -> list[dict]:
    extra = task.get("extra_context") or {}
    cases = extra.get("validation_cases") or []
    subset = (extra.get("retest") or {}).get("ids")
    return [c for c in cases if c["id"] in subset] if subset else cases


def mr_retest_plan(comments: list[dict], task: dict) -> dict:
    """可显示的建议和能否缩小范围分别判断。部分命中仍可展示，但不能据此跳过回归。"""
    extra = task.get("extra_context") or {}
    known = [c["id"] for c in extra.get("validation_cases") or []]
    required = {"1.1", *((extra.get("selftest_gate") or {}).get("failed_ids") or []),
                *(extra.get("revision_required") or [])}
    picked, uncertain = set(required), []
    for comment in comments:
        ids = (comment.get("triage") or {}).get("retest")
        if not isinstance(ids, list) or any(i not in known for i in ids):
            uncertain.append(comment["note_id"])
        if isinstance(ids, list):
            picked.update(i for i in ids if i in known)
    return dict(ids=[i for i in known if i in picked] if comments else [], total=len(known),
                required=[i for i in known if i in required], uncertain=uncertain)


def suggest_retest(comments: list[dict], task: dict) -> list[str]:
    return mr_retest_plan(comments, task)["ids"]


def apply_mr_retest(policy: dict, plan: dict, ids: list[str]) -> dict:
    """合并修复前的建议与修复后的实测影响面，不能用预选范围覆盖全量判定。"""
    if policy["scope"] in ("unchanged", "docs"):
        return policy
    if policy["scope"] == "full":
        return policy
    if plan["uncertain"]:
        return dict(policy, scope="full", ids=[], reason="部分评论影响范围不明，完整回归")
    if not ids:
        return policy
    combined = sorted(set(ids).union(plan["required"], policy.get("ids", [])))
    source = "人工调整" if plan["manual"] else "AI 推荐"
    if plan.get("total") == len(combined):
        return dict(policy, scope="full", ids=[], reason=f"{source}与实际影响覆盖全部场景，完整回归")
    return dict(policy, scope="ui" if policy["scope"] == "ui" else "local", ids=combined,
                reason=f"{source}与实际影响合并复测 {'、'.join(combined)}。{policy['reason']}")


def case_text(cases: list[dict]) -> str:
    if not cases:
        return ""
    lines = [f"{c['id']} | {c['scenario']} | {c['title']}" + (" （新增场景）" if c.get("added") else "")
             for c in cases]
    return "\n## 本轮验收清单（沿用审批编号与预期，新增风险单列）\n" + "\n".join(lines) + "\n"


@dataclass
class Snapshot:
    heads: dict[str, str]
    files: dict[str, bytes | None]
    roots: dict[str, Path]
    fingerprint: str
    context: str = ""


def _git(root: Path, *args: str) -> bytes:
    return subprocess.run(["git", "--no-optional-locks", "-C", str(root), *args],
                          check=True, capture_output=True, timeout=20).stdout


def snapshot(task: dict, ignored: list[str], plan: str) -> Snapshot | None:
    """以 HEAD 和工作树文件内容标识当前代码，有未能安全比较的变更时放弃缩小范围。"""
    repos = get_task_bound_repos(task)
    if not repos:
        return None
    heads, roots, files, modes = {}, {}, {}, {}
    total = 0
    try:
        for repo in repos:
            root = Path(repo["repo_path"])
            slot = repo["repo_slot"]
            roots[slot] = root
            heads[slot] = _git(root, "rev-parse", "HEAD", "--abbrev-ref", "HEAD").decode().strip()
            entries = _git(root, "status", "--porcelain=v1", "--no-renames", "-z", "-uall").split(b"\0")
            for raw in filter(None, entries):
                xy, rel = raw[:2].decode(), raw[3:].decode()
                if _is_ignored_untracked(xy, rel, ignored):
                    continue
                if xy[0] not in (" ", "?"):
                    # 暂存区可能存在另一份改动，不能仅凭工作树免测。
                    return None
                path = root / rel
                if path.is_symlink() or (path.exists() and not path.is_file()):
                    return None
                if path.exists():
                    info = path.stat()
                    modes[f"{slot}::{rel}"] = S_IMODE(info.st_mode)
                    total += info.st_size
                    if total > 16 * 1024 * 1024:
                        return None
                files[f"{slot}::{rel}"] = path.read_bytes() if path.exists() else None
        hashes = {k: hashlib.sha256(v).hexdigest() if v is not None else None for k, v in files.items()}
        context = hashlib.sha256(json.dumps([plan, task.get("selftest_mode"), task.get("test_command")],
                                            sort_keys=True).encode()).hexdigest()
        scope = [heads, hashes, modes, context]
        digest = hashlib.sha256(json.dumps(scope, sort_keys=True).encode()).hexdigest()
        return Snapshot(heads, files, roots, digest, context)
    except (OSError, subprocess.SubprocessError, UnicodeError):
        return None


_RISK = re.compile(
    r"库存|在途|事务|加锁|锁定|并发|状态流转|状态机|权限|金额|支付|数据库|公共|通用|表结构|"
    r"stock|inventory|transaction|synchroniz|lock|concurrent|permission|security|auth|"
    r"装箱|配货|重装|回滚|幂等|撤销|跨仓|全局|计费|余额|缓存|redis|version|status|state|"
    r"mapper|\bsql\b|\b(?:insert|update|delete)\b|(?:^|/|::)(?:common|shared|utils?|store|api)/", re.I)
_UI = {".vue", ".js", ".ts", ".html", ".jsp", ".css", ".scss"}
_SIDE_EFFECT = re.compile(
    r"\b(?:fetch|axios|ajax|post|put|patch|submit|save|remove|dispatch|commit|emit|watch|computed)\b"
    r"|(?:^|\s)(?:if|for|while|return|import|export)\b|=>|v-(?:if|for|model)|@click|\basync\b", re.I)


def _changes(before: Snapshot, after: Snapshot, key: str) -> list[str] | None:
    slot, rel = key.split("::", 1)
    try:
        def lines(snap: Snapshot) -> list[str]:
            data = snap.files[key] if key in snap.files else _git(snap.roots[slot], "show", f"HEAD:{rel}")
            if data is None or b"\0" in data or len(data) > 1_000_000:
                raise ValueError
            if rel.endswith(".java") and b'"""' in data:
                raise ValueError
            return data.decode().splitlines(keepends=True)
        old, new = lines(before), lines(after)
        return [line[1:] for line in list(difflib.unified_diff(old, new, n=0))[2:] if line[0] in "+-"]
    except (OSError, ValueError, subprocess.SubprocessError):
        return None


# 这几级沿用上次的审查和自测结论，不再启动服务。tests 仍会重跑编译和单测。
REUSE = ("unchanged", "docs", "tests")


def _is_test(key: str) -> bool:
    return "/src/test/" in "/" + key.split("::", 1)[1]


def _is_doc(key: str) -> bool:
    path = Path(key.split("::", 1)[1])
    return path.suffix.lower() in (".md", ".rst") and ("docs" in path.parts or path.name == "README.md")


def merge_scope(prev: dict, now: dict) -> dict:
    """上一轮改动还没自测就再次返工（多为审查先打回）时，合并两轮的复测范围，不退回完整回归。"""
    if "full" in (prev["scope"], now["scope"]):
        result = dict(now, scope="full")
        result.pop("ids", None)  # 上轮要求全量时，本轮即使识别出局部编号也不能缩小范围。
        return result
    result = dict(now, reason=f"上一轮改动还没自测，两轮合并复测。{now['reason']}",
                  files=sorted({*prev.get("files", []), *now.get("files", [])}))
    if prev["scope"] in REUSE and now["scope"] in REUSE:
        return dict(result, scope=max(prev["scope"], now["scope"], key=REUSE.index))
    scopes = [p["scope"] for p in (prev, now) if p["scope"] not in REUSE]
    scope = next((s for s in ("manual", "ui") if s in scopes), "local")
    return dict(result, scope=scope, ids=sorted({*prev.get("ids", []), *now.get("ids", [])}))


def delivered_as_tested(before: Snapshot | None, after: Snapshot | None, cleaned: list[str]) -> bool:
    """交付只是把已验证的内容提交了，没有混入其他改动。cleaned 是交付前清理掉的本地临时测试。"""
    if not before or not after or before.context != after.context or before.roots != after.roots:
        return False
    try:
        for slot, root in before.roots.items():
            old, new = before.heads[slot].splitlines(), after.heads[slot].splitlines()
            if old != new and (old[1:] != new[1:] or _git(root, "rev-parse", "HEAD^@").decode().split() != old[:1]):
                return False
        for key, data in before.files.items():
            slot, rel = key.split("::", 1)
            path = before.roots[slot] / rel
            if key not in cleaned and (path.read_bytes() if path.exists() else None) != data:
                return False
        # 提交后工作区里只能剩下交付前就有、没勾选的改动。
        return all(key in before.files for key in after.files)
    except (OSError, subprocess.SubprocessError, UnicodeError):
        return False


def retest_scope(before: Snapshot | None, after: Snapshot | None, *, baseline: str,
                 cases: list[dict], target: str, report: str) -> dict:
    """仅有可信全量验证且变更范围明确时缩小复测，任何不确定情况回退全量。"""
    result = {"scope": "full", "reason": "无有效通过记录或变更范围不明", "target": target[:3000],
              "files": [], "fingerprint": after.fingerprint if after else ""}
    if not before or not after or before.heads != after.heads or before.context != after.context:
        return result
    keys = sorted(k for k in before.files.keys() | after.files.keys()
                  if k not in before.files or k not in after.files or before.files[k] != after.files[k])
    result["files"] = keys
    if before.fingerprint != baseline or (not keys and before.fingerprint != after.fingerprint):
        return result
    if any(delta.strip() != "NONE" for delta in re.findall(r"(?m)^TEST_DATA_DELTA:(.*)$", report)):
        return dict(result, reason="测试数据已变化，完整回归")
    if not keys:
        return dict(result, scope="unchanged", reason="返工前后代码内容一致")
    code = [k for k in keys if not _is_doc(k)]
    # 删除测试会让验证变弱，按普通代码处理。
    if code and all(_is_test(k) and after.files.get(k) is not None for k in code):
        return dict(result, scope="tests", reason="只改了测试代码，编译和单测通过即可")
    changes = []
    for key in code:
        path = Path(key.split("::", 1)[1])
        delta = _changes(before, after, key)
        if not delta:
            return result
        # 只认独占一行的普通注释，避免把字符串、编译指令和行末代码当作注释。
        if path.suffix == ".java" and all(
            line.lstrip().startswith("//") and not re.search(r"\\u|@|noinspection|\*/", line) for line in delta
        ):
            continue
        changes.extend(delta)
    if not changes:
        return dict(result, scope="docs", reason="仅说明文档或独立注释变化")
    if len(keys) > 3 or len(changes) > 100 or _RISK.search("\n".join([target, *keys, *changes])):
        return dict(result, reason="涉及高风险逻辑或跨文件范围较大")
    ids = re.findall(r"(?m)^RETEST_CASES:[ \t]*(.*)$", report)
    if not cases or len(ids) != 1 or not re.fullmatch(r"[\d., ]+", ids[0]):
        return result
    affected = {k.strip() for k in ids[0].split(",")}
    if not affected <= {c["id"] for c in cases}:
        return result
    suffixes = {Path(k).suffix.lower() for k in keys}
    if suffixes <= _UI and re.search(r"展示|文案|回填|样式|布局|显示", target):
        if any(_SIDE_EFFECT.search(line) for line in changes):
            return dict(result, reason="页面变更涉及行为或数据操作，完整回归")
        scope, reason = "ui", "页面改动，复测影响项及主流程"
        if cases[0]["id"] != "1.1":
            return result
        affected.add("1.1")
    elif len(keys) == 1 and suffixes <= {".java", ".py", ".js", ".ts", ".vue", ".kt"} and re.search(
            r"校验|过滤|筛选|排序|格式化|展示|文案|回填|显示", target):
        scope, reason = "local", "局部逻辑变更，复测受影响场景"
    else:
        return result
    return dict(result, scope=scope, reason=reason, ids=sorted(affected))
