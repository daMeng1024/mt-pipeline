"""XXL-JOB 管理端。两套测试执行器只查重和暂停建单，启停仅供生产上线流程。"""
from __future__ import annotations

import json
import re
from datetime import datetime
from http.cookiejar import CookieJar
from pathlib import Path
from urllib import parse, request
from zoneinfo import ZoneInfo

SHANGHAI = ZoneInfo("Asia/Shanghai")
ROUTES = {"CONSISTENT_HASH": "一致性 HASH", "SHARDING_BROADCAST": "分片广播"}
WORK_GROUP = "个人工作消息处理"
ENVS = ("ep", "mx")
TEST_EXECUTORS = ("test", "mttest")
TIME = r"(?:[01]\d|2[0-3]):[0-5]\d"


class FollowupError(RuntimeError):
    """可展示给用户的脱敏错误。"""


def work_chat(workspace_root):
    path = Path(workspace_root).expanduser() / "ongoing/xxl-job/chooseChat.json"
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        result = data["result"]
        if (data["method"] == "chooseChat" and data["success"] is True
                and result["title"] == WORK_GROUP):
            return result
    except (OSError, ValueError, KeyError, TypeError):
        pass
    raise FollowupError(f"请核对{WORK_GROUP}群的 chooseChat.json")


def alarm_chat_id(workspace_root):
    chat_id = work_chat(workspace_root).get("chatId")
    if not isinstance(chat_id, str) or not re.fullmatch(r"chat[0-9a-fA-F]{32}", chat_id):
        raise FollowupError(f"请核对{WORK_GROUP}群的 chooseChat.json 和 chatId，未新建任务")
    return chat_id


def parse_job(todos: list[str]) -> dict:
    """只接管一条明确新增的任务。测试群自由文本不能指定执行器、参数或路由。"""
    lines = [s for s in todos if re.match(r"^(?:XXL[-_ ]?Job\s*)?定时任务(?:配置)?[：:]", s, re.I)]
    if not lines and any(re.search(r"定时任务|xxl[-_ ]?job", s, re.I) for s in todos):
        return {"blocked": "定时任务信息不完整，请人工核对"}
    if not lines:
        return {}
    line = lines[0].replace("`", "")
    if len(lines) != 1 or re.search(r"下线|停用|删除|修改|调整|禁用|不要|无需|仅(?:亿品|梦旋)|仅限|只在", line):
        return {"blocked": "存在多项任务、变更指令或环境限制，请人工核对"}
    handlers = re.findall(r"JobHandler\s*(?:填(?:写)?|[=：:])?\s*([A-Za-z][\w.]{2,127})", line, re.I | re.ASCII)
    exe = re.search(r"(?:执行器\s*[=：:]\s*|为\s*)(trade-[a-z0-9-]+)(?=\s|[，,；;。]|$)", line)
    if len(handlers) != 1 or not exe or not re.search(r"每天|每日", line):
        return {"blocked": "缺少唯一的 JobHandler、执行器或每日调度说明，请人工核对"}
    if re.search(r"(?:任务参数|executorParam)\s*[=:：]\s*(?!空(?:[，,；;。]|$)|默认(?:[，,；;。]|$))\S", line):
        return {"blocked": "存在自定义参数，请人工核对"}
    name = re.search(r"任务名称\s*[=：:]\s*([^；;，,。\n]{1,80})(?:[；;，,。]|$)", line)
    times = re.findall(rf"(?:每天|每日)\s*({TIME})(?![\d:])", line)
    route = "SHARDING_BROADCAST" if re.search(r"路由(?:策略)?\s*[=：:]\s*分片广播", line) else "CONSISTENT_HASH"
    return dict(handler=handlers[0], executor=exe[1], name=name[1].strip() if name else "",
                time=times[0] if len(times) == 1 and "待确认" not in line else "",
                route=route, source=lines[0])


def job_form(group_id: int, spec: dict) -> dict:
    if not re.fullmatch(TIME, spec["time"]) or not spec["name"] or spec["route"] not in ROUTES:
        raise FollowupError("请确认任务名称、路由及每日执行时间")
    hour, minute = map(int, spec["time"].split(":"))
    return dict(jobGroup=group_id, jobDesc=spec["name"], author="孟田",
                alarmEmail="tian.meng@epean.com.cn", scheduleType="CRON",
                scheduleConf=f"0 {minute} {hour} * * ?", glueType="BEAN",
                executorHandler=spec["handler"], executorParam="",
                executorRouteStrategy=spec["route"], misfireStrategy="DO_NOTHING",
                executorBlockStrategy="DISCARD_LATER", executorTimeout=0,
                executorFailRetryCount=0, childJobId="", triggerStatus=0)


class XxlAdmin:
    def __init__(self, config, env: str, spec: dict, query):
        self.env, self.spec, self.query = env, spec, query
        if env not in ENVS + TEST_EXECUTORS or not re.fullmatch(r"trade-[a-z0-9-]+", spec["executor"]):
            raise FollowupError("未知环境或执行器")
        target = "test" if env in TEST_EXECUTORS else env
        schema = "xxl_job21_test" if target == "test" else "xxl-job21"
        app = "mttest" if env == "mttest" else "xxl-job-executor-" + spec["executor"]
        rows = query(target, "information_schema",
                     f"SELECT id,app_name FROM `{schema}`.xxl_job_group "
                     f"WHERE app_name='{app}' LIMIT 2")
        if not rows or len(rows) != 1 or rows[0]["app_name"] != app:
            raise FollowupError(f"{env.upper()} 无法唯一定位执行器 {app}")
        self.group = int(rows[0]["id"])
        self.app = app
        self.form = job_form(self.group, spec)
        self.workspace_root = config.paths.agent_workspace_root
        root = Path(config.paths.agent_root_dir or "/mnt/d/agent").expanduser()
        cfg = json.loads((root / "config/xxl-job/xxl-job-login.json").read_text())["environments"][target]
        self.url = re.sub(r"/(?:auth/)?(?:login|doLogin)$", "", cfg["url"].rstrip("/"))
        if target == "test" and parse.urlsplit(self.url).hostname != "test.epean.cn":
            raise FollowupError("测试调度中心地址不匹配，未操作")
        self.opener = request.build_opener(request.HTTPCookieProcessor(CookieJar()))
        self._post("/auth/doLogin", userName=cfg["username"], password=cfg["password"], ifRemember="off")
        if target == "test":
            page = self._post("/jobgroup/pageList", start=0, length=100, appname=app, title="")
            if [r["id"] for r in page["data"] if r.get("appname") == app] != [self.group]:
                raise FollowupError(f"测试调度中心执行器 {app} 与测试库不一致，未操作")

    def _post(self, path, **form):
        try:
            with self.opener.open(self.url + path, parse.urlencode(form).encode(), timeout=12) as resp:
                data = json.load(resp)
            if data.get("code") == 200:
                return data.get("data")
        except Exception:
            pass
        raise FollowupError(f"{self.env.upper()} XXL-JOB {path} 未返回成功，请回读确认")

    def _lookup(self, expected_id=None):
        page = self._post("/jobinfo/pageList", start=0, length=100, jobGroup=self.group,
                          triggerStatus=-1, jobDesc="", executorHandler=self.spec["handler"], author="")
        if not isinstance(page, dict) or not isinstance(page.get("data"), list) or int(page["total"]) > len(page["data"]):
            raise FollowupError("XXL-JOB 查询结果不完整")
        rows = [r for r in page["data"] if r.get("executorHandler") == self.spec["handler"]]
        if not rows and not expected_id:
            return None
        if (len(rows) != 1 or int(rows[0]["jobGroup"]) != self.group
                or (expected_id and int(rows[0]["id"]) != expected_id)):
            raise FollowupError(f"{self.env.upper()} 任务 ID 不一致或存在同名 Handler，已停止操作")
        return rows[0]

    def find_existing_id(self):
        """测试环境按执行器和 Handler 查重。保留他人任务，即使调度、路由、负责人不同。"""
        row = self._lookup()
        return int(row["id"]) if row else None

    def read(self, expected_id=None, *, created_chat_id=None):
        row = self._lookup(expected_id)
        if not row:
            return None
        diff = [k for k, v in self.form.items() if k not in ("triggerStatus", "alarmEmail")
                and ("" if row.get(k) is None else str(row[k])) != str(v)]
        if created_chat_id and (row.get("alarmDingtalkChatId") != created_chat_id
                                or row.get("alarmEmail") != self.form["alarmEmail"]):
            raise FollowupError(f"{self.env.upper()} 新建后告警群或邮件回读不一致，请核对")
        if diff or row.get("triggerStatus") not in (0, 1):
            raise FollowupError(f"{self.env.upper()} 已有任务配置不一致，未覆盖（{', '.join(diff)}）")
        ts = int(row.get("triggerNextTime") or 0)
        return {"id": int(row["id"]), "running": bool(row["triggerStatus"]),
                "next": datetime.fromtimestamp(ts / 1000, SHANGHAI).strftime("%Y-%m-%d %H:%M") if ts else ""}

    def create_paused(self):
        chat_id = alarm_chat_id(self.workspace_root)
        result = self._post("/jobinfo/insert", **self.form, alarmDingtalkChatId=chat_id)
        job = self.read(int(result) if str(result).isdigit() else None, created_chat_id=chat_id)
        if not job or job["running"]:
            raise FollowupError(f"{self.env.upper()} 新建后未确认暂停状态，请核对")
        return job

    def online(self):
        rows = self.query(self.env, "information_schema",
                          "SELECT COUNT(*) AS n FROM `xxl-job21`.xxl_job_registry "
                          f"WHERE registry_group='EXECUTOR' AND registry_key='{self.app}' "
                          "AND update_time >= DATE_SUB(NOW(), INTERVAL 90 SECOND)")
        return bool(rows and int(rows[0]["n"]) > 0)

    def switch(self, job_id: int, running: bool):
        if self.env not in ENVS:
            raise FollowupError("测试任务不参与生产启停")
        job = self.read(job_id)
        if job["running"] != running:
            self._post("/jobinfo/start" if running else "/jobinfo/stop", **{"ids[]": job_id})
            job = self.read(job_id)
            if job["running"] != running:
                raise FollowupError(f"{self.env.upper()} 启停结果未通过回读")
        return job

    def last_run(self, job_id, since):
        return self.first_run(job_id, since, order="DESC")

    def first_run(self, job_id, since, *, order="ASC"):
        since = datetime.fromisoformat(since).strftime("%Y-%m-%d %H:%M:%S")
        rows = self.query(self.env, "information_schema",
                          "SELECT trigger_code, handle_code FROM `xxl-job21`.xxl_job_log "
                          f"WHERE job_id={int(job_id)} AND trigger_time >= '{since}' ORDER BY id {order} LIMIT 1")
        if rows is None:
            raise FollowupError(f"{self.env.upper()} 运行记录查询失败")
        if not rows:
            return ""
        trigger, handle = (int(rows[0][k] or 0) for k in ("trigger_code", "handle_code"))
        if trigger not in (0, 200) or handle not in (0, 200):
            return "失败"
        return "成功" if trigger == handle == 200 else "执行中"
