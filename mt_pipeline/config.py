"""配置加载与校验。"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Dict, List, Optional

import yaml
from pydantic import BaseModel, Field

# Claude 的 --allowedTools 要求 MCP 通配符指定服务名，跨服务的 mcp__* 会被忽略。
DEFAULT_CLAUDE_READONLY_TOOLS = (
    "Read,Glob,Grep,"
    "Bash(git *),Bash(codegraph *),Bash(python3 *),Bash(python *),Bash(ls *),Bash(cat *),Bash(head *),Bash(tail *),Bash(wc *),"
    "mcp__codegraph__*"
)
DEFAULT_CLAUDE_WRITE_TOOLS = "Read,Edit,Write,Glob,Grep,Bash,mcp__codegraph__*"
# 定时任务 AI 执行：只能编辑已有文件（无 Write）+ 无副作用的检查命令
DEFAULT_CRON_EXEC_TOOLS = (
    "Read,Edit,Glob,Grep,"
    "Bash(bash -n *),Bash(sh -n *),Bash(python3 -m py_compile *),Bash(python -m py_compile *),"
    "Bash(shellcheck *),Bash(ls *),Bash(cat *),Bash(head *),Bash(tail *),Bash(grep *),"
    "Bash(diff *),Bash(stat *),Bash(file *),Bash(wc *)"
)


class ServerConfig(BaseModel):
    host: str = "127.0.0.1"
    port: int = 18900
    base_url: str = "http://127.0.0.1:18900"


class PathsConfig(BaseModel):
    db_path: str = "data/mt_pipeline.db"
    log_dir: str = "data/logs"
    agent_workspace_root: str = "~/agent-workspace"
    zentao_api_script: str = ""
    zentao_python: str = "python3"
    zentao_base_url: str = ""
    seafile_download_script: str = ""
    mr_create_script: str = ""
    build_queue_script: str = ""
    trade_cloud_local_script: str = ""
    service_log_root: str = "/mnt/d/agent/logs/trade-cloud"
    shaniu_send_bin: str = ""
    shaniu_config: str = ""
    dws_wrapper_bin: str = "dws-wrapper"
    templates_dir: str = ""
    agent_root_dir: str = ""


class ProductQAConfig(BaseModel):
    enabled: bool = True
    poll_interval_sec: int = 300
    auto_resume_on_reply: bool = True
    dingtalk_base_id: str = ""
    dingtalk_table_id: str = ""
    field_task_desc: str = ""
    field_product_user: str = ""
    field_tester_user: str = ""
    field_tester_text: str = ""


class NotificationsConfig(BaseModel):
    enabled: bool = True


class DingTalkControlConfig(BaseModel):
    """钉钉专属控制群 0 AI 额度轮询与全流程交互配置。"""

    enabled: bool = False
    group_id: str = ""
    group_name: str = "mt-pipeline 研发控制台"
    webhook_url: str = ""  # 可选：群自定义机器人 Webhook URL 或 token（配置后由左侧机器人回复，视觉与你彻底分离）
    webhook_secret: str = ""  # 可选：自定义机器人「加签」密钥 SEC...（如使用关键词「mt」可留空）
    send_md_files: bool = False  # 默认 false：由左侧机器人按章节分段发全文 + 附极简阅读页链接（绝不用本人账号发文件）；设为 true 才由本人 OAuth 上传 .md 文件
    poll_interval_sec: int = 15  # 轮询间隔（秒，可按需调整，0 AI 额度）
    allow_group_deliver: bool = True  # 允许在群里回复「确认交付」直接执行 mr-create.sh
    mirror_notifications: bool = True  # 自动把流水线状态与决策摘要卡同步推到此控制群
    state_file: str = "data/dingtalk_control_state.json"


class MrWatchConfig(BaseModel):
    """GitLab MR 评审意见（changes-requested）0 额度轮询与熔断升级配置。"""

    enabled: bool = True
    poll_interval_sec: int = 300
    auto_fix: bool = False  # 默认半自动：先通知，人工点击后再启动修复
    quiet_window_sec: int = 180  # 评审静默后，半自动模式集中只读核实，自动修复模式沿用原流程。
    max_retries: int = 2
    escalate_after_min: int = 60


class QuotaConfig(BaseModel):
    """AI 套餐额度只读缓存配置（Claude OAuth / AGY CLI / Codex CLI，0 AI 额度）。"""

    enabled: bool = True
    cache_ttl_sec: int = 600  # 默认 10 分钟（600 秒）缓存；0 表示仅手动刷新
    min_manual_interval_sec: int = 15  # 手动刷新最小保护间隔，避免频繁触发上游 429
    timeout_sec: int = 15
    providers: List[str] = Field(default_factory=lambda: ["claude", "agy", "codex"])
    claude_credentials_path: str = "~/.claude/.credentials.json"
    claude_usage_url: str = "https://api.anthropic.com/api/oauth/usage"
    agy_bin: str = "agy"


class ProjectHarnessConfig(BaseModel):
    """本机单项目标准化契约（构建/单测/启动/项目红线），不污染业务仓 git。"""

    display_name: str = ""
    short_name: str = ""
    title_keywords: List[str] = Field(default_factory=list)
    build_mode: str = "custom"  # maven_auto（按子模块）| maven_single（根 POM）| gradle | custom | none
    use_build_queue: bool = False
    default_test_cmd: str = ""
    build_env: Dict[str, str] = Field(default_factory=dict)  # 项目级构建环境变量（如老 Gradle 需独立 JAVA_HOME / ANDROID_HOME）
    local_start_script: str = ""
    windows_print_template: str = ""  # 只读提取 Windows 启动器和 JRE，不复用安装目录的配置和 jar
    health_url: str = ""
    rules: List[str] = Field(default_factory=list)


class PipelineBehaviorConfig(BaseModel):
    build_test_auto_fix_max_rounds: int = 2
    default_selftest_mode: str = "auto_local"  # unit_only | auto_local | manual_local
    max_task_cost_usd: float = 8.0  # 单任务跨阶段总预算硬上限（0 表示不限）
    plan_chat_fresh_hint_rounds: int = 3  # 闸门 A 续聊超过 N 轮在页面提示建议开新会话
    proof_of_work_strict: bool = False  # 默认软门禁：红/黄灯置顶展示，可勾选理由强制放行
    selftest_stall_alert_min: int = 5  # 自动自测超过 N 分钟未打卡即控制群告警「可能卡住」（0 关闭）
    selftest_idle_timeout_min: int = 15  # 自动自测连续 N 分钟无打卡进展才判定卡住终止（取代固定 1800s 硬顶；0 回退固定 timeout_sec）
    selftest_long_run_alert_min: int = 60  # 自动自测总耗时每满 N 分钟发控制群提醒但不终止（0 关闭）
    parallel_prep_test_data: bool = True  # 闸门 A 批准后并行启动测试数据准备协线程（unit_only 自动跳过）
    prep_test_data_join_timeout_sec: int = 180  # 进入 SELFTEST 前最多额外等待造数收尾秒数（超时软降级不阻断）
    prep_test_data_build_delay_sec: float = 3.0  # 从 build_test 单跑时延迟秒数，避开 EXIT=3 构建锁秒退白烧额度
    build_lock_wait_timeout_min: int = 45  # 编译和自测遇到本机服务被占用时最长排队分钟数（0 表示立即失败），等流水台里其他任务的自测不受此限制
    build_lock_poll_sec: int = 20  # 排队期间查询是否空闲的间隔秒数


class PlanReviewConfig(BaseModel):
    """方案复核。engines 按阶段一对一，放不下多个复核引擎，所以单列一段。"""

    auto: bool = True  # 首版方案和新会话重分析后自动复核；续聊不自动跑，可在闸门 A 手动点
    # 取与方案作者不同的前两家。留空表示不启用
    reviewers: List["StageEngineConfig"] = Field(default_factory=list)


class GitConfig(BaseModel):
    branch_author: str = "dev"
    no_proxy_hosts: List[str] = Field(
        default_factory=lambda: ["127.0.0.1", "localhost"]
    )
    ignored_untracked: List[str] = Field(
        default_factory=lambda: [
            "CLAUDE.md",
            "CLAUDE.local.md",
            ".codegraph/",
            ".agents/",
            ".playwright-cli/",
            ".specify/",
            ".codex-run/",
            ".gradle/",
            ".idea/",
            ".openidea/",
        ]
    )


class StageEngineConfig(BaseModel):
    engine: str = "claude"  # claude | agy | codex | mock
    model: str = ""
    effort: str = ""  # 思考强度（空=不传，按 CLI 默认）：claude/agy --effort，codex -c model_reasoning_effort
    timeout_sec: int = 900
    readonly: bool = True
    allowed_tools: str = ""
    extra_args: List[str] = Field(default_factory=list)
    max_budget_usd: float = 0.0  # 单阶段费用硬上限（0=不限；claude 透传 --max-budget-usd）
    max_tool_calls: int = 80  # 单阶段工具调用轮次硬上限（0=不限；三引擎通用兜底）


class CronAdminConfig(BaseModel):
    """定时任务工作台（当前用户 crontab）。日常查看 0 AI 额度，AI 只在用户对某条任务主动发起时调用。"""

    enabled: bool = True
    backup_dir: str = "data/crontab-backups"  # 每次写入前备份当前 crontab（相对路径按项目根目录）
    run_log_dir: str = "data/cron-runs"  # 「立即执行」的输出日志
    log_tail_lines: int = 3  # 列表里每条任务展示的日志末尾行数
    ai_run_dir: str = "data/cron-ai-runs"  # 单条任务 AI 执行记录、备份与引擎日志
    ai_allowed_roots: List[str] = Field(default_factory=list)  # 除 HOME 外 AI 还可修改脚本的目录（如 /mnt/d/agent）
    # 单条任务「分析给建议」（只读）
    ai: StageEngineConfig = Field(
        default_factory=lambda: StageEngineConfig(
            engine="claude",
            model="sonnet",
            effort="low",
            timeout_sec=240,
            readonly=True,
            allowed_tools="Read,Grep,Glob",
            max_tool_calls=10,
        )
    )
    # 单条任务「确认执行并自测」（可改 crontab 工作副本 + 确认的脚本；claude 时按工具白名单限制）
    ai_exec: StageEngineConfig = Field(
        default_factory=lambda: StageEngineConfig(
            engine="claude",
            model="sonnet",
            effort="medium",
            timeout_sec=900,
            readonly=False,
            allowed_tools=DEFAULT_CRON_EXEC_TOOLS,
            max_tool_calls=60,
        )
    )


class MemoryWebConfig(BaseModel):
    """本地记忆库看板页签（按需拉起并同源反代 `mem web`，enabled 控制顶部页签展示与路由开关）。"""

    enabled: bool = True
    mem_bin: str = "mem"
    host: str = "127.0.0.1"
    port: int = 8770


class OdcTargetDbConfig(BaseModel):
    """ODC 单个生产环境目标数据库匹配契约。"""

    enabled: bool = True
    database_id: int = 0  # 若填写 >0 的整数则直接精确指定 ODC databaseId；0 表示按 schema_name + keywords 自动唯一匹配
    project_id: int = 0  # 可选：0 表示自动读取匹配数据库所属的 ODC project.id
    schema_name: str = "trade_online"
    keywords: List[str] = Field(default_factory=list)


class OdcConfig(BaseModel):
    """OceanBase Developer Center (ODC 4.4.x) 数据库变更工单自动提交配置。"""

    enabled: bool = True
    base_url: str = "https://odc.epean.cn"
    username: str = ""
    password: str = ""
    verify_ssl: bool = False
    timeout_sec: int = 25
    ticket_mode: str = "multi_db"  # multi_db=同SQL同项目合并提1张多库变更单(MULTIPLE_ASYNC, 如 [[18,34]]) | per_db=按库分别提单(ASYNC)
    error_strategy: str = "ABORT"  # ABORT(停止任务) | CONTINUE(忽略错误继续)
    timeout_hours: int = 48
    generate_rollback_plan: bool = True
    targets: Dict[str, OdcTargetDbConfig] = Field(
        default_factory=lambda: {
            "ep": OdcTargetDbConfig(
                enabled=True,
                schema_name="trade_online",
                keywords=["亿品", "epean", "ep"],
            ),
            "mx": OdcTargetDbConfig(
                enabled=True,
                schema_name="trade_online",
                keywords=["梦旋", "梦璇", "mengxuan", "mx"],
            ),
        }
    )


class MasterReleaseConfig(BaseModel):
    """测试测完通知群监听、Master MR 冲突自愈与自动去 Draft 指派组长配置。"""

    enabled: bool = False  # 默认 False 避免单测环境起真实 dws 轮询；本机 config.yaml 设为 true 启用
    notify_group_id: str = ""  # 订单组代码提交通知群 openConversationId（留空也可按 notify_group_name 自动搜索）
    notify_group_name: str = "订单组代码提交通知群"
    mention_names: List[str] = Field(default_factory=lambda: ["孟田"])
    poll_interval_sec: int = 30
    state_file: str = "data/master_release_state.json"

    gitlab_hostname: str = "gitlab.epean.cn"
    gitlab_verify_ssl: bool = False
    gitlab_projects: List[str] = Field(
        default_factory=lambda: [
            "root/trade_cloud",
            "web/trade-web",
            "root/epean_trade_print",
            "root/epean_trade_app",
        ]
    )
    project_key_to_gitlab: Dict[str, str] = Field(
        default_factory=lambda: {
            "trade_cloud": "root/trade_cloud",
            "trade-web": "web/trade-web",
            "epean_trade_print": "root/epean_trade_print",
            "epean_trade_app": "root/epean_trade_app",
        }
    )
    project_assignees: Dict[str, str] = Field(
        default_factory=lambda: {
            "root/trade_cloud": "wupy",
            "web/trade-web": "wupy",
            "root/epean_trade_print": "",
            "root/epean_trade_app": "",
        }
    )

    # SQL 业务影响与定时更新阈值
    default_schema: str = "trade_online"
    small_table_max_rows: int = 100_000  # 达到这个行数算大表，批量修数据建议晚上执行
    schedule_hour: int = 22  # 选择晚上执行时的时间点（默认 22:00）
    schedule_minute: int = 0

    # Master MR 冲突自动处理护栏
    auto_resolve_conflicts: bool = True
    max_merge_commits: int = 190  # 低于 GitLab 200 commit push hook 限制
    ai_conflict_heal_enabled: bool = True
    max_ai_conflict_files: int = 5
    conflict_heal_engine: StageEngineConfig = Field(
        default_factory=lambda: StageEngineConfig(
            engine="claude",
            model="sonnet",
            effort="medium",
            timeout_sec=420,
            readonly=False,
            allowed_tools=DEFAULT_CLAUDE_WRITE_TOOLS,
            max_budget_usd=0.8,
            max_tool_calls=25,
        )
    )


def _default_projects() -> Dict[str, ProjectHarnessConfig]:
    return {}


class RepoPoolEntry(BaseModel):
    name: str
    project: str
    path: str
    base_branch: str = "master"


class AppConfig(BaseModel):
    server: ServerConfig = Field(default_factory=ServerConfig)
    paths: PathsConfig = Field(default_factory=PathsConfig)
    notifications: NotificationsConfig = Field(default_factory=NotificationsConfig)
    dingtalk_control: DingTalkControlConfig = Field(
        default_factory=DingTalkControlConfig
    )
    product_qa: ProductQAConfig = Field(default_factory=ProductQAConfig)
    mr_watch: MrWatchConfig = Field(default_factory=MrWatchConfig)
    quotas: QuotaConfig = Field(default_factory=QuotaConfig)
    pipeline: PipelineBehaviorConfig = Field(default_factory=PipelineBehaviorConfig)
    plan_review: PlanReviewConfig = Field(default_factory=PlanReviewConfig)
    projects: Dict[str, ProjectHarnessConfig] = Field(default_factory=_default_projects)
    git: GitConfig = Field(default_factory=GitConfig)
    cron_admin: CronAdminConfig = Field(default_factory=CronAdminConfig)
    memory_web: MemoryWebConfig = Field(default_factory=MemoryWebConfig)
    odc: OdcConfig = Field(default_factory=OdcConfig)
    master_release: MasterReleaseConfig = Field(default_factory=MasterReleaseConfig)
    engines: Dict[str, StageEngineConfig] = Field(
        default_factory=lambda: {
            "clarify": StageEngineConfig(
                engine="claude",
                timeout_sec=600,
                readonly=True,
                allowed_tools=DEFAULT_CLAUDE_READONLY_TOOLS,
                max_tool_calls=25,
            ),
            "analyze": StageEngineConfig(
                engine="claude",
                timeout_sec=900,
                readonly=True,
                allowed_tools=DEFAULT_CLAUDE_READONLY_TOOLS,
            ),
            "implement": StageEngineConfig(
                engine="claude",
                timeout_sec=1800,
                readonly=False,
                allowed_tools=DEFAULT_CLAUDE_WRITE_TOOLS,
            ),
            "selftest": StageEngineConfig(
                engine="claude",
                timeout_sec=1800,
                readonly=False,
                allowed_tools=DEFAULT_CLAUDE_WRITE_TOOLS,
            ),
            "review": StageEngineConfig(
                engine="agy",
                model="gemini-4-neon-high",
                timeout_sec=600,
                readonly=True,
            ),
            "draft_mr": StageEngineConfig(
                engine="claude",
                timeout_sec=600,
                readonly=True,
                allowed_tools=DEFAULT_CLAUDE_READONLY_TOOLS,
            ),
        }
    )
    repo_pool: List[RepoPoolEntry] = Field(default_factory=list)


def default_config_path() -> Path:
    env_path = os.environ.get("MT_PIPELINE_CONFIG")
    if env_path:
        return Path(env_path)
    return Path(__file__).resolve().parent.parent / "config.yaml"


def load_config(path: Optional[Path | str] = None) -> AppConfig:
    cfg_path = Path(path) if path else default_config_path()
    if not cfg_path.exists():
        return AppConfig()
    with cfg_path.open("r", encoding="utf-8") as f:
        raw = yaml.safe_load(f) or {}
    return AppConfig.model_validate(raw)
