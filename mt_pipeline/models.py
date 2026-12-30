"""领域模型、状态机枚举与 API 请求契约。"""

from __future__ import annotations

from enum import Enum
from typing import Any, Literal, Dict, List, Optional

from pydantic import BaseModel, Field

from mt_pipeline.case_revision import CaseChange


class ItemType(str, Enum):
    TASK = "task"
    BUG = "bug"


class SelftestMode(str, Enum):
    UNIT_ONLY = "unit_only"
    AUTO_LOCAL = "auto_local"
    MANUAL_LOCAL = "manual_local"


class TaskStatus(str, Enum):
    QUEUED = "QUEUED"
    INTAKE = "INTAKE"
    CLARIFYING = "CLARIFYING"  # 需求解读：大白话 + 流程图重写产品需求
    ANALYZING = "ANALYZING"
    WAIT_PLAN_APPROVAL = "WAIT_PLAN_APPROVAL"  # 闸门 A：方案审批 & 多轮续聊
    IMPLEMENTING = "IMPLEMENTING"
    BUILDING_TESTING = "BUILDING_TESTING"  # 确定性构建锁编译与单测门禁
    SELFTESTING = "SELFTESTING"
    WAIT_MANUAL_SELFTEST = "WAIT_MANUAL_SELFTEST"  # manual_local 模式等待人工自测确认
    REVIEWING = "REVIEWING"
    WAIT_REVIEW_DECISION = "WAIT_REVIEW_DECISION"  # 独立审查命中 P0 阻断，等待人工决策
    DRAFTING_MR = "DRAFTING_MR"
    WAIT_MR_APPROVAL = "WAIT_MR_APPROVAL"  # 闸门 B：复核报告/草稿 + 勾文件
    DELIVERING = "DELIVERING"
    DELIVERED = "DELIVERED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
    MANUAL_TAKEOVER = "MANUAL_TAKEOVER"


STAGE_ORDER: List[str] = [
    "intake",
    "clarify",
    "analyze",
    "implement",
    "build_test",
    "selftest",
    "review",
    "draft_mr",
    "deliver",
    "release",
]


class CreateTaskRequest(BaseModel):
    planning_mode: Literal["legacy", "openspec"] = "legacy"
    zentao_ref: str = Field(
        ...,
        description="禅道编号或链接，如 18760、task-18760、bug-20096 或完整 URL",
    )
    item_type: Optional[ItemType] = Field(default=None)
    project: str = Field(default="trade_cloud")
    target_projects: Optional[List[str]] = Field(
        default=None,
        description="可选：预设需修改的 1~N 个目标项目；留空则由接单与方案分析自动识别",
    )
    auto_detect_project: bool = Field(
        default=False,
        description="设为 true 时允许在接单与方案阶段按禅道内容与代码核实自动纠偏目标项目",
    )
    selftest_mode: SelftestMode = Field(default=SelftestMode.AUTO_LOCAL)
    test_command: str = Field(
        default="",
        description="可选：自定义 build_test 阶段的 mvn/gradle 命令（留空则自动按 git diff 推断）",
    )
    repo_slot: Optional[str] = Field(default=None)
    existing_branch: Optional[str] = Field(default=None)
    user_notes: str = Field(default="")
    manual_title: Optional[str] = Field(default=None)
    manual_desc: Optional[str] = Field(default=None)
    skip_zentao_fetch: bool = Field(default=False)
    engine_overrides: Dict[str, Dict[str, Any]] = Field(default_factory=dict)
    auto_start: bool = Field(default=True)


class UploadAttachmentRequest(BaseModel):
    filename: str = Field(default="screenshot.png", description="原始图片文件名")
    data_url: str = Field(..., min_length=1, description="Base64 Data URL 或纯 Base64 字符串")


class ClarifyRequirementRequest(BaseModel):
    feedback: str = Field(default="", description="可选：补充纠偏口径或要求重点画清的流程")
    images: List[str] = Field(
        default_factory=list,
        description="通过 /attachments 上传后的图片文件名列表",
    )
    also_reanalyze: bool = Field(
        default=False,
        description="默认 false（仅只读生成/刷新 requirement.md，不重置当前任务阶段）；设为 true 则同步重跑方案分析并停在闸门 A",
    )
    fresh_session: bool = Field(default=False)


class UpdateRequirementRequest(BaseModel):
    content: str = Field(..., description="手工修订后的 docs/requirement.md 内容")


class SyncRequirementRequest(BaseModel):
    plan_content: Optional[str] = None
    plan_hash: str = ""
    check_only: bool = False


class PlanReviewRequest(BaseModel):
    spec_version: Optional[str] = None
    plan_content: Optional[str] = None  # 页面上改过但未保存的方案


class ChatPlanRequest(BaseModel):
    spec_version: Optional[str] = None
    action: Literal["ask", "revise"] = "ask"
    message: str = Field(default="", description="回答待确认取舍点、追问或纠偏指令（可仅发图片）")
    images: List[str] = Field(
        default_factory=list,
        description="通过 /attachments 上传后的图片文件名列表",
    )
    fresh_session: bool = Field(
        default=False,
        description="默认 false（使用原 session_id 续聊省 token）；设为 true 强制开新会话重分析",
    )


class ApprovePlanRequest(BaseModel):
    spec_version: Optional[str] = None
    plan_content: Optional[str] = Field(default=None)
    extra_instructions: str = Field(default="")
    images: List[str] = Field(
        default_factory=list,
        description="通过 /attachments 上传后的图片文件名列表",
    )
    selftest_mode: Optional[SelftestMode] = Field(default=None)
    test_command: Optional[str] = Field(default=None)
    implement_engine: Optional[str] = Field(
        default=None, description="可选：批准时顺便指定编码阶段引擎（claude/agy/codex/mock）"
    )
    implement_model: Optional[str] = Field(
        default=None, description="可选：批准时顺便指定编码阶段模型名"
    )
    target_projects: Optional[List[str]] = Field(
        default=None,
        description="可选：闸门 A 确认本次编码需绑定修改的 1~N 个目标项目（如 ['trade_cloud', 'trade-web']）",
    )
    preferred_slots: Optional[Dict[str, str]] = Field(
        default=None,
        description="可选：按项目指定希望锁定的具体仓库槽位（project -> slot_name）",
    )
    test_schema_ready: bool = Field(default=False, description="已确认本方案依赖的测试库表结构就绪，不授权执行 SQL")
    allow_external_api: bool = Field(
        default=False,
        description="显式授权开关：默认 false（严禁造数/自测调用或间接触发任何外部三方 API）；仅勾选并填写白名单后按范围放行",
    )
    external_api_whitelist: str = Field(
        default="",
        description="当 allow_external_api=true 时必填：允许触发的具体外部三方 API / 业务动作范围",
    )
    deny_external_api: bool = Field(
        default=False,
        description="方案标注涉及外部 API 而本次不授权时，人工确认仍按严禁执行",
    )


class RejectPlanRequest(BaseModel):
    feedback: str = Field(default="", description="纠偏意见（默认续聊修订方案，可仅发图片）")
    images: List[str] = Field(
        default_factory=list,
        description="通过 /attachments 上传后的图片文件名列表",
    )
    fresh_session: bool = Field(default=False)


class ConfirmSelftestRequest(BaseModel):
    evidence_note: str = Field(
        default="", description="人工自测记录与证据（页面入口、操作、核对结果，可仅附截图）"
    )
    images: List[str] = Field(
        default_factory=list,
        description="通过 /attachments 上传后的图片文件名列表",
    )
    passed: bool = Field(default=True, description="true=起草 MR；false=打回编码修复")
    fresh_session: bool = Field(
        default=True,
        description="打回修复时默认开新会话（Fresh Context），取消勾选可强行续聊原编码会话",
    )


class ReviewDecisionRequest(BaseModel):
    case_changes: List[CaseChange] = Field(default_factory=list)
    decision: str = Field(..., pattern="^(fix|ignore)$", description="fix=打回编码修复；ignore=忽略继续起草MR")
    note: str = Field(default="", description="补充说明或要求修复的重点")
    images: List[str] = Field(
        default_factory=list,
        description="通过 /attachments 上传后的图片文件名列表",
    )
    fresh_session: bool = Field(
        default=True,
        description="跨阶段打回默认开新会话（Fresh Context），取消勾选可强行续聊原编码会话",
    )
    selftest_mode: Optional[SelftestMode] = Field(
        default=None,
        description="可选：回炉修复时切换自测模式（如小改动切 unit_only 跳过重跑全量 UI 自测）",
    )


class CodeFeedbackRequest(BaseModel):
    case_changes: List[CaseChange] = Field(default_factory=list)
    feedback: str = Field(default="", description="对当前分支代码提出的修改意见清单（可仅附截图）")
    images: List[str] = Field(
        default_factory=list,
        description="通过 /attachments 上传后的图片文件名列表",
    )
    fresh_session: bool = Field(
        default=True,
        description="默认开新会话（Fresh Context：喂入方案 + 当前分支真实 diff + 意见清单），取消勾选可续聊原编码会话",
    )
    selftest_mode: Optional[SelftestMode] = Field(
        default=None,
        description="可选：本轮修改后切换自测模式（unit_only / auto_local / manual_local）",
    )
    retest_ids: List[str] = Field(
        default_factory=list,
        description="可选：人工指定本轮复测的验收编号，留空由系统按实际改动判断",
    )


class UpdateDraftRequest(BaseModel):
    commit_message: Optional[str] = None
    mr_title: Optional[str] = None
    mr_description: Optional[str] = None
    zentao_note: Optional[str] = None
    mr_comment_replies: Optional[Dict[str, str]] = None


class ApproveMrRequest(BaseModel):
    files: List[str] = Field(default_factory=list)
    write_zentao_note: bool = Field(default=True)
    auto_reply_mr_comments: bool = Field(
        default=True,
        description="推送成功后是否自动向 GitLab 回复并标记 Resolved 本轮待收口的 MR 评审评论",
    )
    mr_comment_replies: Optional[Dict[str, str]] = Field(
        default=None,
        description="可选：用户在闸门 B 微调后的各评论回复文案（note_id -> 回复正文）",
    )
    commit_message: Optional[str] = None
    mr_title: Optional[str] = None
    mr_description: Optional[str] = None
    zentao_note: Optional[str] = None
    dry_run_only: bool = Field(default=False)
    force_ignore_pow: bool = Field(
        default=False,
        description="交付证明（Proof of Work）有未达标项时，人工勾选确认强制放行",
    )
    force_reason: str = Field(default="", description="强制放行原因说明")
    sql_strategy: str = Field(
        default="",
        pattern="^(|AUTO|TIMER|MANUAL)$",
        description="交付时确认的生产 SQL 执行方式，空表示没有 SQL 或沿用默认规则",
    )


class RetryStageRequest(BaseModel):
    stage: Optional[str] = Field(default=None)
    feedback: str = Field(default="")
    images: List[str] = Field(
        default_factory=list,
        description="通过 /attachments 上传后的图片文件名列表",
    )
    resume_session: bool = Field(
        default=True,
        description="是否在有历史 session_id 时优先续聊",
    )
    engine: Optional[str] = Field(
        default=None, description="可选：本次重跑前切换该阶段 AI 引擎（claude/agy/codex/mock）"
    )
    model: Optional[str] = Field(
        default=None, description="可选：本次重跑前切换该阶段模型名"
    )
    external_api_whitelist: str = Field(
        default="", description="可选：重跑自测时补充授权的外部三方 API / 业务动作范围，留空沿用原授权"
    )


class EnqueueInboxItem(BaseModel):
    planning_mode: Literal["legacy", "openspec"] = "legacy"
    zentao_id: str = Field(..., min_length=1)
    item_type: ItemType = Field(default=ItemType.TASK)
    title: Optional[str] = Field(default=None)
    project: Optional[str] = Field(default=None)
    selftest_mode: SelftestMode = Field(default=SelftestMode.AUTO_LOCAL)
    repo_slot: Optional[str] = Field(default=None)
    user_notes: str = Field(default="")


class EnqueueInboxRequest(BaseModel):
    items: List[EnqueueInboxItem] = Field(..., min_length=1)
    auto_start: bool = Field(
        default=True,
        description="入台后是否立即启动流水线推进到方案审批（闸门 A）",
    )


class UpdateProductInquiryRequest(BaseModel):
    channel: Optional[str] = Field(default=None, pattern="^(group|dm)$")
    product_name: Optional[str] = None
    product_user_id: Optional[str] = None
    product_open_id: Optional[str] = None
    product_source: Optional[str] = None
    tester_name: Optional[str] = None
    tester_user_id: Optional[str] = None
    group_name: Optional[str] = None
    extra_member_ids: Optional[List[str]] = None
    draft_title: Optional[str] = None
    draft_content: Optional[str] = None


class SendProductInquiryRequest(BaseModel):
    channel: str = Field(default="group", pattern="^(group|dm)$", description="group=建任务专项群并@产品；dm=直接钉钉私聊产品")
    product_user_id: str = Field(..., min_length=1, description="产品同事的钉钉 userId")
    product_name: str = Field(default="", description="产品同事姓名")
    product_open_id: str = Field(default="", description="产品同事 openDingTalkId（用于群内 @）")
    product_source: Optional[str] = None
    tester_name: str = Field(default="", description="测试同事姓名（建群时自动拉入）")
    tester_user_id: str = Field(default="", description="测试同事钉钉 userId（建群时自动拉入）")
    group_name: str = Field(default="", description="专项群名称（留空自动生成 #编号 标题）")
    extra_member_ids: List[str] = Field(default_factory=list, description="可选：额外拉入群的成员 userId")
    draft_title: str = Field(..., min_length=1, description="消息标题")
    draft_content: str = Field(..., min_length=1, description="消息正文")


class AbsorbProductReplyRequest(BaseModel):
    spec_version: Optional[str] = None
    reply_ids: Optional[List[str]] = Field(default=None, description="可选：指定吸收哪些回复消息 ID，不传则吸收全部未消费回复")
    extra_note: str = Field(default="", description="附加给 AI 续聊方案的补充说明")
    images: List[str] = Field(
        default_factory=list,
        description="通过 /attachments 上传后的图片文件名列表",
    )


class MrWatchFixRequest(BaseModel):
    case_changes: List[CaseChange] = Field(default_factory=list)
    # 分开传递，后端才能针对自动项复核原场景、范围与评论来源。
    auto_case_changes: List[CaseChange] = Field(default_factory=list)
    note_ids: Optional[List[int]] = Field(
        default=None, description="可选：指定按哪些评审评论 note_id 修复，不传则按全部待处理评论修复"
    )
    extra_note: str = Field(default="", description="补充给修复代理的说明")
    images: List[str] = Field(
        default_factory=list,
        description="通过 /attachments 上传后的图片文件名列表",
    )
    fresh_session: bool = Field(default=True, description="MR 评审修复默认开新会话（Fresh Context）")
    override_escalation: bool = Field(
        default=False,
        description="若已触发 retries/escalateAfter 熔断升级，需勾选人工放行后再修一轮",
    )
    selftest_mode: Optional[SelftestMode] = Field(
        default=None,
        description="可选：本轮 MR 评审修复使用的自测模式（不传沿用任务当前模式）",
    )
    retest_ids: Optional[List[str]] = Field(
        default=None,
        description="可选：本轮复测的验收编号。不传采用只读核实的建议，传空列表由系统按实际改动判断",
    )


class MrWatchToggleRequest(BaseModel):
    enabled: bool = Field(..., description="是否开启 MR 评审意见后台轮询")


class MrCommentReplyItem(BaseModel):
    note_id: int = Field(..., description="GitLab 评论 note_id")
    reply_body: str = Field(default="", description="要发给 GitLab MR 审核人的回复文本（为空且 resolve=False 时仅本地归档）")
    resolve: bool = Field(default=True, description="是否同时在 GitLab 标记该讨论为 Resolved")
    mark_handled: bool = Field(default=True, description="是否从待处理队列移入已处理队列")


class MrWatchReplyResolveRequest(BaseModel):
    items: List[MrCommentReplyItem] = Field(
        default_factory=list, description="待回复并解决的评论列表（支持单条或批量）"
    )


class MrWatchPrepareProductQARequest(BaseModel):
    note_ids: Optional[List[int]] = Field(
        default=None, description="可选：指定哪些评论整理为产品确认问题；不传则自动取所有 ask_product / partial_ask 条目"
    )


class MrWatchProductAnswersRequest(BaseModel):
    product_answers: str = Field(
        default="", description="产品最终确认口径（支持手动填写或编辑钉钉回读结果，合并修复时自动带入）"
    )


class MrWatchAbsorbProductRepliesRequest(BaseModel):
    reply_ids: Optional[List[str]] = Field(
        default=None, description="私聊防串单待确认消息中勾选属于本单的消息 ID"
    )
    extra_note: str = Field(default="", description="可选补充说明")


class RaiseBudgetRequest(BaseModel):
    max_task_cost_usd: Optional[float] = Field(
        default=None, ge=0, description="本任务总费用上限（USD，0 表示不限）"
    )
    stage_budgets: Optional[Dict[str, float]] = Field(
        default=None,
        description="按阶段覆盖本任务单轮费用上限（USD，0 表示该阶段不限），如 {'analyze': 3.0}",
    )
    stage_tool_calls: Optional[Dict[str, int]] = Field(
        default=None,
        description="可选：按阶段覆盖工具调用轮次上限（0 表示不限）",
    )
    stage_engines: Optional[Dict[str, Dict[str, str]]] = Field(
        default=None,
        description="可选：按阶段覆盖 AI 引擎与模型名，如 {'implement': {'engine': 'codex', 'model': ''}}",
    )


class GlobalEngineDefaultsRequest(BaseModel):
    max_task_cost_usd: Optional[float] = Field(
        default=None, ge=0, description="全局默认单任务总预算上限（USD，0 表示不限）"
    )
    stages: Dict[str, Dict[str, Any]] = Field(
        default_factory=dict,
        description="按阶段更新全局默认 engine / model / effort / max_budget_usd / max_tool_calls",
    )


class UpdateQuotaConfigRequest(BaseModel):
    cache_ttl_sec: int = Field(
        ...,
        ge=0,
        le=86400,
        description="额度缓存有效期（秒）：0 表示仅手动刷新，其他需在 60~86400 之间",
    )


class ReleaseFollowupRequest(BaseModel):
    action: str = Field(pattern="^(refresh|configure|start|pause|cancel|reply)$")
    name: str = Field(default="", max_length=80, pattern=r"^[^\r\n]*$")
    daily: str = Field(default="", pattern=r"^(|(?:[01]\d|2[0-3]):[0-5]\d)$")
    route: str = Field(default="CONSISTENT_HASH", pattern="^(CONSISTENT_HASH|SHARDING_BROADCAST)$")
    deployed: bool = False


class MasterReleaseRequest(BaseModel):
    dry_run: bool = Field(
        default=False,
        description="true=只读预检冲突、SQL风险与目标MR而不做外部写操作；false=正式执行",
    )
    strategy_override: str = Field(
        default="",
        pattern="^(|AUTO|TIMER|MANUAL|auto|timer|manual)$",
        description="可选：这次指定 SQL 执行方式（AUTO=立即，TIMER=22:00 定时，MANUAL=人工到 ODC 执行）",
    )
