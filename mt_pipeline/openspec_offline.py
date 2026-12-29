"""OpenSpec 规格校验和验收表转换。独立的离线评测入口不会修改任务。"""
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory

import yaml

from mt_pipeline.rework import external_api_notes, plan_cases
from mt_pipeline.stage_results import assess_selftest, is_key_case


def _cli(root: Path, *args: str) -> str:
    result = subprocess.run(
        ["openspec", *args], cwd=root, timeout=15, check=True, capture_output=True,
        env={**os.environ, "OPENSPEC_TELEMETRY": "0", "DO_NOT_TRACK": "1"},
    )
    return result.stdout.decode("utf-8")


def cli_version(root: Path) -> str:
    version = _cli(root, "--version").strip()
    if version not in ("1.6.0", "2.4.2"):
        raise ValueError("请使用 OpenSpec 1.6.0 或 2.4.2")
    return version


def render(spec: str, mapping: list[dict], *, generated: bool = False) -> str:
    """仅接受单份 ADDED、每场景一组 WHEN/THEN。按显式映射绑定编号，改名须更新映射。"""
    ids = {row["name"]: row for row in mapping}
    keys = {row["id"]: row for row in mapping}
    if (len(ids) != len(mapping) or len(keys) != len(mapping) or "1.1" not in keys
            or any(not re.fullmatch(r"[1-9]\d*\.\d+", key) for key in keys)
            or any(type(row["key"]) is not bool for row in mapping) or not keys["1.1"]["key"]):
        raise ValueError("编号或标题重复、编号非法、缺主流程或关键标记无效")

    lines = ["## 验收场景", "", "| 编号 | 场景 | 预期 |", "| --- | --- | --- |"]
    cases = []
    # CLI 的变更摘要会丢失场景标题。正文不能识别时停止，防止少读一个条件却仍然通过。
    header, *sections = re.split(r"(?m)^### Requirement: ", spec.strip())
    if header.strip() != "## ADDED Requirements" or not sections:
        raise ValueError("仅支持 ADDED Requirements")
    for section in sections:
        rule, *scenarios = re.split(r"(?m)^#### Scenario: ", section)
        if not scenarios or re.search(r"(?m)^\s*(?:#|- \*\*)", rule) or "SHALL" not in rule:
            raise ValueError("要求缺少场景或含不支持的段落")
        rule = " ".join(rule.strip().splitlines())
        for block in scenarios:
            match = re.fullmatch(r"(.+)\n- \*\*WHEN\*\* (.+)\n- \*\*THEN\*\* (.+)", block.strip())
            if not match or not all(part.strip() for part in match.groups()):
                raise ValueError("仅支持单行场景名、WHEN 和 THEN")
            name, when, then = match.groups()
            row = ids.pop(name, None)
            if not row:
                raise ValueError(f"场景重复或未指定编号 {name}")
            scenario = ("[关键] " if row["key"] else "") + f"{name}（{when}）"
            title = then if generated else f"{then}（约束：{rule}）"
            case = {"id": row["id"], "scenario": scenario, "title": title}
            cases.append(case)
            lines.append("| " + " | ".join(v.replace("|", r"\|") for v in case.values()) + " |")
            if is_key_case(case) != row["key"]:
                raise ValueError("关键标记冲突")
    plan = "\n".join(lines) + "\n"
    if ids or not cases or external_api_notes(plan) or plan_cases(plan) != cases:
        raise ValueError("编号有遗漏或 Pipeline 回读不一致")
    return plan


def convert(change: Path, mapping: list[dict], *, generated: bool = False) -> dict:
    """只把固定输入复制到临时项目。OpenSpec 验证和开发步骤读取失败时不生成结果。"""
    specs = list((change / "specs").glob("*/spec.md"))
    if len(specs) != 1:
        raise ValueError("当前只支持一个能力规格")
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        target = root / "openspec/changes/offline-replay"
        (root / "openspec/specs").mkdir(parents=True)
        for src in [specs[0], change / "tasks.md", change / "proposal.md", change / "design.md",
                    change / ".openspec.yaml"]:
            if src.resolve() != change.resolve() / src.relative_to(change) or not src.is_file():
                raise ValueError("缺少输入或路径越界")
            dest = target / src.relative_to(change)
            dest.parent.mkdir(parents=True, exist_ok=True)
            if src.name == ".openspec.yaml":
                if yaml.safe_load(src.read_text(encoding="utf-8")).get("schema") != "spec-driven":
                    raise ValueError("只支持 spec-driven")
                continue
            dest.write_bytes(src.read_bytes())

        version = cli_version(root)
        check = json.loads(_cli(root, "validate", "offline-replay", "--strict", "--no-interactive", "--json"))
        if [item["valid"] for item in check["items"]] != [True]:
            raise ValueError("OpenSpec 校验失败")
        data = json.loads(_cli(root, "instructions", "apply", "--change", "offline-replay", "--json"))
        tasks = data["tasks"]
        if (data["schemaName"] != "spec-driven" or not isinstance(tasks, list) or not tasks
                or data["progress"]["total"] != len(tasks)
                or any(not data["contextFiles"].get(k) for k in ("proposal", "design", "specs", "tasks"))
                or any(not t["description"].strip() or type(t["done"]) is not bool for t in tasks)):
            raise ValueError("开发步骤缺失或数量不符")
        plan = render((target / specs[0].relative_to(change)).read_text(encoding="utf-8"), mapping, generated=generated)
        return {"plan": plan, "cases": plan_cases(plan), "tasks": tasks, "cli": version}


@dataclass(frozen=True)
class Run:
    instance: str
    revision: int
    batch: str
    baseline: str
    snapshot: str
    mode: str
    environment: str
    dependencies: str

    def scope(self) -> tuple:
        return self.instance, self.baseline, self.snapshot, self.mode, self.environment, self.dependencies


@dataclass(frozen=True)
class Check:
    """人工核对的绑定。expected 是规范化 JSON，可一次比对多个业务字段及行数。"""
    id: str
    scenario: str
    title: str
    method: str
    assertion: str
    expected: str
    mode: str


@dataclass(frozen=True)
class Evidence:
    run: Run
    check: Check
    status: str
    actual: str


def assess(run: Run, checks: list[Check], reports: list[Evidence], *, previous: tuple[Evidence, ...] = (),
           failed: tuple[str, ...] = (), affected: set[str] | None = None) -> dict:
    """只接收本轮报告及显式挑选的上轮证据。影响未知时全部重测，旧失败必须本轮通过。"""
    required = [dict(id=c.id, scenario=c.scenario, title=c.title) for c in checks]
    ids = {c.id for c in checks}
    if (not checks or len(ids) != len(checks) or not all(v.strip() for v in (*run.scope(), run.batch))
            or run.revision < 1 or any(not re.fullmatch(r"[1-9]\d*\.\d+", key) for key in ids)
            or any(not all(v.strip() for v in vars(c).values()) for c in checks)):
        raise ValueError("缺少执行范围、唯一编号或人工核对的断言")
    current = {r.check.id: r for r in reports}
    history = {r.check.id: r for r in previous}
    if len(current) != len(reports) or len(history) != len(previous) or current.keys() - ids:
        raise ValueError("报告编号重复或与清单不符")
    items, reused = [], {}
    outstanding = set(failed)
    for key, old in history.items():
        if old.run.instance != run.instance:
            continue
        if old.status == "fail" or (old.status == "pass" and old.actual != old.check.expected):
            outstanding.add(key)
    # 未指出影响范围，或范围内出现无法定位的编号时，禁止复用任何旧结果。
    retest = ids if affected is None or not affected <= ids else affected | outstanding
    for case, check in zip(required, checks):
        key = check.id
        report = current.get(key)
        old = history.get(key)
        if (not report and key not in retest and old and check.mode == run.mode
                and old.run.scope() == run.scope() and 0 < old.run.revision <= run.revision
                and old.run.batch.strip() and old.run.batch != run.batch and old.check == check
                and old.status == "pass" and old.actual == check.expected):
            reused[key] = {"revision": old.run.revision, "batch": old.run.batch}
            report = old
        status = "blocked"
        if report and (report.run == run or key in reused) and report.check == check and check.mode == run.mode:
            if report.status in ("fail", "skip"):
                status = report.status
            elif report.status == "pass" and report.actual.strip():
                status = "pass" if report.actual == check.expected else "fail"
        items.append(dict(case, status=status, note=status))
    result = assess_selftest({"items": items}, "离线回放", required, sorted(outstanding))
    if result.get("key_skipped"):
        result["status"] = "blocked"
    return dict(result, reused=reused, retest=[i["id"] for i in items if i["status"] != "pass"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("change", type=Path)
    parser.add_argument("mapping", type=Path)
    args = parser.parse_args()
    print(json.dumps(convert(args.change, json.loads(args.mapping.read_text(encoding="utf-8"))),
                     ensure_ascii=False, indent=2))
