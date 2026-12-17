"""生产上线 SQL 提取、防测试脚本污染与表行数风险分级模块（0 AI 额度）。

职责：
1. 从禅道交付备注（【相关SQL】/【需人工处理】）及任务工作区 `sql/pending/` 提取待上线生产 SQL，
   严格过滤测试造数/查询脚本与 `-- 回退` 注释，区分亿品(ep)与梦旋(mx)目标环境。
2. 按确定性语法规则 + `ep-mysql-search` 生产只读查表行数（`information_schema.TABLES.TABLE_ROWS`）
   判定执行策略：
   - 不影响业务 -> `AUTO`（ODC 立即执行）：
     * `CREATE TABLE` 新建表
     * 配置/字典/角色/资源/打印模板白名单小表 `INSERT`（或实测行数 < 阈值的小表 `INSERT`）
     * 仅含可空或带 `DEFAULT` 值的 `ALTER TABLE ... ADD COLUMN`，且目标生产表实测行数均 < 阈值（默认 100,000）
   - 可能影响业务 -> `TIMER`（ODC 晚上 22:00 左右定时执行）：
     * 大表（>= 100,000 行）`ALTER TABLE`、加/改索引、改/删列、无默认值 `NOT NULL` 加列
     * 任何存量表 `UPDATE` / `DELETE` / `REPLACE` / `DROP` / `TRUNCATE`
     * 生产表行数查询失败时的安全保守兜底
3. 同步提取禅道【需人工处理】及钉钉测试通知中的非 SQL 人工项（如 XXL-JOB 定时任务、角色授权、Nacos 配置）。
"""

from __future__ import annotations

import json
import os
import re
import subprocess
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Callable, Dict, Iterable, List, Optional, Sequence, Set, Tuple

DEFAULT_SAFE_INSERT_TABLE_PATTERNS: Tuple[str, ...] = (
    "sys_config",
    "sys_config_*",
    "sys_role",
    "sys_role_*",
    "sys_resource",
    "sys_resource_*",
    "sys_biz_dict",
    "sys_biz_dict_*",
    "sys_dict",
    "sys_dict_*",
    "print_template",
    "print_template_*",
    "sys_i18n*",
    "i18n_*",
)

EXCLUDED_SQL_DIR_NAMES: Set[str] = {
    "test",
    "tests",
    "done",
    "executed",
    "backup",
    "bak",
    "archive",
    "tmp",
}

EXCLUDED_SQL_FILENAME_RE = re.compile(
    r"(?:^|[-_.])(test|testdata|query|select|check|mock|sample|verify|rollback)(?:[-_.]|$)"
    r"|(?:联调|造数|重测|自测|测试数据|测试库|查询|只读|排查|回退)",
    re.IGNORECASE,
)

READONLY_FIRST_KEYWORDS: Set[str] = {
    "select",
    "show",
    "desc",
    "describe",
    "explain",
    "use",
    "set",
}

ENV_EP = "ep"
ENV_MX = "mx"
ALL_PROD_ENVS: Tuple[str, str] = (ENV_EP, ENV_MX)
ENV_LABELS: Dict[str, str] = {
    ENV_EP: "亿品",
    ENV_MX: "梦旋",
}

# (env_key, schema_name, table_name) -> Optional[int]
RowCounterFn = Callable[[str, str, str], Optional[int]]


@dataclass
class SqlItem:
    sql: str
    stmt_type: str  # CREATE_TABLE | ALTER_TABLE | INSERT | UPDATE | DELETE | OTHER
    table_name: str
    schema_name: str
    target_envs: List[str] = field(default_factory=lambda: [ENV_EP, ENV_MX])
    source: str = ""
    purpose: str = ""
    risk_level: str = "HIGH"  # LOW | HIGH
    risk_reason: str = ""
    table_rows: Dict[str, Optional[int]] = field(default_factory=dict)

    @property
    def is_ddl(self) -> bool:
        return self.stmt_type in ("CREATE_TABLE", "ALTER_TABLE", "DROP_TABLE")


@dataclass
class SqlReleasePlan:
    items: List[SqlItem] = field(default_factory=list)
    execution_strategy: str = "NONE"  # NONE | AUTO | TIMER
    scheduled_time_ms: Optional[int] = None
    scheduled_time_str: str = ""
    non_sql_todos: List[str] = field(default_factory=list)
    skipped_files: List[str] = field(default_factory=list)
    warnings: List[str] = field(default_factory=list)

    @property
    def has_sql(self) -> bool:
        return len(self.items) > 0

    def envs_with_sql(self) -> List[str]:
        present: List[str] = []
        for env_key in ALL_PROD_ENVS:
            if any(env_key in it.target_envs for it in self.items):
                present.append(env_key)
        return present

    def build_sql_for_env(self, env_key: str) -> str:
        """按 DDL 在前、DML 在后的稳定顺序拼接指定生产环境的完整 SQL 脚本。"""
        indexed = [
            (idx, it)
            for idx, it in enumerate(self.items)
            if env_key in it.target_envs
        ]
        if not indexed:
            return ""
        indexed.sort(key=lambda pair: (0 if pair[1].is_ddl else 1, pair[0]))
        chunks: List[str] = []
        for _, it in indexed:
            stmt = it.sql.strip()
            if not stmt.endswith(";"):
                stmt = stmt + ";"
            if it.purpose:
                chunks.append(f"-- {it.purpose}\n{stmt}")
            else:
                chunks.append(stmt)
        return "\n\n".join(chunks).strip() + "\n"


def split_sql_statements(raw_text: str) -> List[str]:
    """词法级剥离 SQL 单行/块注释并按顶层分号切分可执行语句（保护引号字面量内的分号与注释符）。"""
    text = (raw_text or "").replace("\r\n", "\n").replace("\r", "\n")
    n = len(text)
    i = 0
    buf: List[str] = []
    statements: List[str] = []
    in_single = False
    in_double = False
    in_backtick = False

    while i < n:
        ch = text[i]
        nxt = text[i + 1] if i + 1 < n else ""

        if in_single:
            buf.append(ch)
            if ch == "\\" and i + 1 < n:
                buf.append(text[i + 1])
                i += 2
                continue
            if ch == "'" and nxt == "'":
                buf.append(nxt)
                i += 2
                continue
            if ch == "'":
                in_single = False
            i += 1
            continue

        if in_double:
            buf.append(ch)
            if ch == "\\" and i + 1 < n:
                buf.append(text[i + 1])
                i += 2
                continue
            if ch == '"' and nxt == '"':
                buf.append(nxt)
                i += 2
                continue
            if ch == '"':
                in_double = False
            i += 1
            continue

        if in_backtick:
            buf.append(ch)
            if ch == "`":
                in_backtick = False
            i += 1
            continue

        # 单行注释: -- (MySQL 规范要求 -- 后跟空白/控制符或行尾，兼容直接 --) 或 #
        if (ch == "-" and nxt == "-") or ch == "#":
            end_nl = text.find("\n", i)
            if end_nl == -1:
                break
            buf.append("\n")
            i = end_nl + 1
            continue

        # 块注释: /* ... */（保留 MySQL 条件执行注释 /*! ... */ 除外，生产普通变更视为注释剥离）
        if ch == "/" and nxt == "*" and (i + 2 >= n or text[i + 2] != "!"):
            end_blk = text.find("*/", i + 2)
            if end_blk == -1:
                break
            buf.append(" ")
            i = end_blk + 2
            continue

        if ch == "'":
            in_single = True
            buf.append(ch)
            i += 1
            continue
        if ch == '"':
            in_double = True
            buf.append(ch)
            i += 1
            continue
        if ch == "`":
            in_backtick = True
            buf.append(ch)
            i += 1
            continue

        if ch == ";":
            stmt = "".join(buf).strip()
            buf = []
            if stmt:
                statements.append(stmt + ";")
            i += 1
            continue

        buf.append(ch)
        i += 1

    tail = "".join(buf).strip()
    if tail:
        statements.append(tail + ";")

    # 过滤掉纯空白或只读核对查询（SELECT / SHOW / DESC / EXPLAIN）
    executable: List[str] = []
    for st in statements:
        m_kw = re.match(r"^\s*([A-Za-z]+)", st)
        if not m_kw:
            continue
        first_kw = m_kw.group(1).lower()
        if first_kw in READONLY_FIRST_KEYWORDS:
            continue
        executable.append(st)
    return executable


def _normalize_sql_fingerprint(sql: str) -> str:
    """生成用于去重对比的 SQL 归一化指纹（忽略空白差异与大小写，保留引号字面量）。"""
    out: List[str] = []
    in_quote: Optional[str] = None
    i = 0
    s = sql.strip().rstrip(";").strip()
    while i < len(s):
        ch = s[i]
        if in_quote:
            out.append(ch)
            if ch == "\\" and i + 1 < len(s):
                out.append(s[i + 1])
                i += 2
                continue
            if ch == in_quote:
                in_quote = None
            i += 1
            continue
        if ch in ("'", '"'):
            in_quote = ch
            out.append(ch)
            i += 1
            continue
        if ch == "`":
            i += 1
            continue
        if ch.isspace():
            if out and out[-1] != " ":
                out.append(" ")
            i += 1
            continue
        out.append(ch.lower())
        i += 1
    return "".join(out).strip()


def _strip_quoted_literals(sql: str) -> str:
    """将单/双引号字符串替换为空占位符，避免 COMMENT '修改索引' 中的关键字干扰 DDL 子句识别。"""
    out: List[str] = []
    in_quote: Optional[str] = None
    i = 0
    while i < len(sql):
        ch = sql[i]
        if in_quote:
            if ch == "\\" and i + 1 < len(sql):
                i += 2
                continue
            if ch == in_quote and i + 1 < len(sql) and sql[i + 1] == in_quote:
                i += 2
                continue
            if ch == in_quote:
                out.append("''")
                in_quote = None
            i += 1
            continue
        if ch in ("'", '"'):
            in_quote = ch
            i += 1
            continue
        out.append(ch)
        i += 1
    return "".join(out)


def _parse_qualified_table(raw_ident: str, default_schema: str) -> Tuple[str, str]:
    cleaned = (raw_ident or "").strip().rstrip("(").strip()
    parts = [p.strip().strip("`").strip('"') for p in cleaned.split(".") if p.strip()]
    if len(parts) >= 2:
        return parts[-2], parts[-1]
    if len(parts) == 1:
        return default_schema, parts[0]
    return default_schema, ""


def parse_stmt_type_and_table(
    sql: str, *, default_schema: str = "trade_online"
) -> Tuple[str, str, str]:
    """返回 (stmt_type, schema_name, table_name)。"""
    s = (sql or "").strip()
    ident_pat = r"(`[^`]+`|[A-Za-z0-9_$]+)(?:\s*\.\s*(`[^`]+`|[A-Za-z0-9_$]+))?"

    m_create = re.match(
        rf"^\s*CREATE\s+(?:TEMPORARY\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?({ident_pat})",
        s,
        re.IGNORECASE,
    )
    if m_create:
        sch, tbl = _parse_qualified_table(m_create.group(1), default_schema)
        return "CREATE_TABLE", sch, tbl

    m_alter = re.match(
        rf"^\s*ALTER\s+TABLE\s+({ident_pat})",
        s,
        re.IGNORECASE,
    )
    if m_alter:
        sch, tbl = _parse_qualified_table(m_alter.group(1), default_schema)
        return "ALTER_TABLE", sch, tbl

    m_insert = re.match(
        rf"^\s*INSERT\s+(?:IGNORE\s+)?(?:INTO\s+)?({ident_pat})",
        s,
        re.IGNORECASE,
    )
    if m_insert:
        sch, tbl = _parse_qualified_table(m_insert.group(1), default_schema)
        return "INSERT", sch, tbl

    m_update = re.match(
        rf"^\s*UPDATE\s+(?:LOW_PRIORITY\s+)?(?:IGNORE\s+)?({ident_pat})",
        s,
        re.IGNORECASE,
    )
    if m_update:
        sch, tbl = _parse_qualified_table(m_update.group(1), default_schema)
        return "UPDATE", sch, tbl

    m_delete = re.match(
        rf"^\s*DELETE\s+(?:LOW_PRIORITY\s+|QUICK\s+|IGNORE\s+)*FROM\s+({ident_pat})",
        s,
        re.IGNORECASE,
    )
    if m_delete:
        sch, tbl = _parse_qualified_table(m_delete.group(1), default_schema)
        return "DELETE", sch, tbl

    m_drop = re.match(
        rf"^\s*DROP\s+(?:TEMPORARY\s+)?TABLE\s+(?:IF\s+EXISTS\s+)?({ident_pat})",
        s,
        re.IGNORECASE,
    )
    if m_drop:
        sch, tbl = _parse_qualified_table(m_drop.group(1), default_schema)
        return "DROP_TABLE", sch, tbl

    return "OTHER", default_schema, ""


def _matches_table_whitelist(
    table_name: str, patterns: Sequence[str] = DEFAULT_SAFE_INSERT_TABLE_PATTERNS
) -> bool:
    low = (table_name or "").strip().lower()
    if not low:
        return False
    for pat in patterns:
        p = pat.strip().lower()
        if not p:
            continue
        if p.endswith("*"):
            if low.startswith(p[:-1]):
                return True
        elif low == p:
            return True
    return False


def _split_top_level_commas(clause_text: str) -> List[str]:
    parts: List[str] = []
    cur: List[str] = []
    depth = 0
    for ch in clause_text:
        if ch == "(":
            depth += 1
            cur.append(ch)
        elif ch == ")":
            depth = max(0, depth - 1)
            cur.append(ch)
        elif ch == "," and depth == 0:
            seg = "".join(cur).strip()
            if seg:
                parts.append(seg)
            cur = []
        else:
            cur.append(ch)
    tail = "".join(cur).strip()
    if tail:
        parts.append(tail)
    return parts


def _inspect_alter_clauses_low_risk(sql: str) -> Tuple[bool, str]:
    """判断 ALTER TABLE 是否仅包含低风险的『可空或带 DEFAULT 值的新增列』。
    返回 (is_safe_add_column_only, detail_reason)。
    """
    stripped = _strip_quoted_literals(sql).strip().rstrip(";").strip()
    m = re.match(
        r"^\s*ALTER\s+TABLE\s+(?:`[^`]+`|[A-Za-z0-9_$]+)(?:\s*\.\s*(?:`[^`]+`|[A-Za-z0-9_$]+))?\s+(.*)$",
        stripped,
        re.IGNORECASE | re.DOTALL,
    )
    if not m:
        return False, "无法解析 ALTER TABLE 子句"

    body = m.group(1).strip()
    sub_clauses = _split_top_level_commas(body)
    if not sub_clauses:
        return False, "ALTER TABLE 子句为空"

    high_risk_kw = re.compile(
        r"\b(DROP|MODIFY|CHANGE|RENAME|INDEX|KEY|UNIQUE|FULLTEXT|SPATIAL|CONSTRAINT|FOREIGN|PARTITION|CONVERT|FORCE|OPTIMIZE|ALGORITHM\s*=\s*COPY|LOCK\s*=\s*(?:SHARED|EXCLUSIVE))\b",
        re.IGNORECASE,
    )

    for sub in sub_clauses:
        s_clean = sub.strip()
        # 必须在检查 ADD COLUMN 前先查是否实际上是 ADD INDEX / ADD UNIQUE / ADD PRIMARY KEY / ADD CONSTRAINT
        if re.match(
            r"^ADD\s+(?:UNIQUE|INDEX|KEY|FULLTEXT|SPATIAL|PRIMARY|CONSTRAINT|FOREIGN)\b",
            s_clean,
            re.IGNORECASE,
        ):
            return False, f"包含索引或约束变更 ({s_clean.split()[1].upper()})"
        if not re.match(r"^ADD\s+(?:COLUMN\s+)?", s_clean, re.IGNORECASE):
            return False, f"包含非新增列操作 ({s_clean[:36]})"
        # 移除开头的 ADD [COLUMN] <列名> 后检查剩余列属性中是否有高危关键字（注意排除 PRIMARY KEY / UNIQUE 等列级索引）
        rest = re.sub(
            r"^ADD\s+(?:COLUMN\s+)?(?:IF\s+NOT\s+EXISTS\s+)?(?:`[^`]+`|[A-Za-z0-9_$]+)\s+",
            "",
            s_clean,
            count=1,
            flags=re.IGNORECASE,
        )
        m_hr = high_risk_kw.search(rest)
        if m_hr:
            return False, f"新增列附带索引/约束或改表选项 ({m_hr.group(1).upper()})"
        has_not_null = bool(re.search(r"\bNOT\s+NULL\b", rest, re.IGNORECASE))
        has_default = bool(re.search(r"\bDEFAULT\b", rest, re.IGNORECASE))
        if has_not_null and not has_default:
            return False, "新增 NOT NULL 列未声明 DEFAULT 默认值"

    return True, "仅新增可空或带 DEFAULT 默认值列"


def make_ep_mysql_row_counter(
    *,
    ep_mysql_script: str | Path = "/home/epean/code/epean/epean-skills/skills/ep-mysql-search/scripts/ep_mysql_search.py",
    python_cmd: Optional[List[str]] = None,
    timeout_sec: int = 15,
) -> RowCounterFn:
    """构造基于 ep-mysql-search 只读脚本的生产表行数查询函数（带单次运行内存缓存）。"""
    script_path = Path(ep_mysql_script).expanduser()
    cache: Dict[Tuple[str, str, str], Optional[int]] = {}

    if python_cmd is None:
        skills_venv_py = Path("/home/epean/.local/share/epean-skills/venv/bin/python")
        if skills_venv_py.is_file():
            base_py = [str(skills_venv_py), "-X", "utf8"]
        else:
            base_py = [
                "uv",
                "run",
                "--no-project",
                "--with",
                "PyMySQL",
                "python",
                "-X",
                "utf8",
            ]
    else:
        base_py = list(python_cmd)

    def _query_rows(env_key: str, schema_name: str, table_name: str) -> Optional[int]:
        key = (env_key, schema_name.lower(), table_name.lower())
        if key in cache:
            return cache[key]
        if not script_path.is_file() or not table_name:
            cache[key] = None
            return None
        if not re.match(r"^[A-Za-z0-9_$]+$", schema_name) or not re.match(
            r"^[A-Za-z0-9_$]+$", table_name
        ):
            cache[key] = None
            return None

        env_label = ENV_LABELS.get(env_key, env_key)
        sql = (
            "SELECT TABLE_ROWS FROM information_schema.TABLES "
            f"WHERE TABLE_SCHEMA = '{schema_name}' AND TABLE_NAME = '{table_name}' LIMIT 1"
        )
        cmd = [
            *base_py,
            str(script_path),
            "--env",
            env_label,
            "--database",
            "information_schema",
            "--sql",
            sql,
            "--connect-timeout",
            "6",
            "--read-timeout",
            "8",
            "--json",
        ]
        try:
            proc = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=timeout_sec,
            )
            if proc.returncode != 0:
                cache[key] = None
                return None
            data = json.loads((proc.stdout or "").strip())
            rows = data.get("rows") or []
            if not rows:
                # 生产库中该表尚不存在（例如同批次前序 CREATE TABLE 新建的表）记为 0 行
                cache[key] = 0
                return 0
            first = rows[0] if isinstance(rows[0], dict) else {}
            raw_val = first.get("TABLE_ROWS")
            if raw_val is None:
                raw_val = first.get("table_rows")
            val = int(raw_val) if raw_val is not None else 0
            cache[key] = max(0, val)
            return cache[key]
        except Exception:
            cache[key] = None
            return None

    return _query_rows


def classify_sql_item(
    item: SqlItem,
    *,
    row_counter: Optional[RowCounterFn] = None,
    small_table_max_rows: int = 100_000,
    safe_insert_patterns: Sequence[str] = DEFAULT_SAFE_INSERT_TABLE_PATTERNS,
    newly_created_tables: Optional[Set[str]] = None,
) -> SqlItem:
    """对单条 SqlItem 填充 risk_level、risk_reason 与 table_rows。"""
    created_set = {t.lower() for t in (newly_created_tables or set())}
    tbl_low = (item.table_name or "").lower()

    if item.stmt_type == "CREATE_TABLE":
        item.risk_level = "LOW"
        item.risk_reason = f"CREATE TABLE `{item.table_name}` 新建表不影响存量业务"
        return item

    if item.stmt_type == "INSERT":
        if tbl_low in created_set:
            item.risk_level = "LOW"
            item.risk_reason = f"向同批次新建表 `{item.table_name}` 初始化插入数据"
            return item
        if _matches_table_whitelist(item.table_name, safe_insert_patterns):
            item.risk_level = "LOW"
            item.risk_reason = f"配置/字典/权限白名单小表 `{item.table_name}` INSERT"
            return item
        if row_counter and item.table_name:
            counts: Dict[str, Optional[int]] = {}
            for env_k in item.target_envs:
                counts[env_k] = row_counter(env_k, item.schema_name, item.table_name)
            item.table_rows = counts
            if all(v is not None and v < small_table_max_rows for v in counts.values()):
                rows_desc = ", ".join(f"{k}={v:,}" for k, v in counts.items() if v is not None)
                item.risk_level = "LOW"
                item.risk_reason = (
                    f"小表 `{item.table_name}` INSERT（生产行数 {rows_desc} < {small_table_max_rows:,}）"
                )
                return item
            rows_desc = ", ".join(
                f"{k}={v:,}" if v is not None else f"{k}=未知"
                for k, v in counts.items()
            )
            item.risk_level = "HIGH"
            item.risk_reason = (
                f"业务表 `{item.table_name}` INSERT（生产行数 {rows_desc}，按避峰策略定 22:00）"
            )
            return item

        item.risk_level = "HIGH"
        item.risk_reason = f"非白名单表 `{item.table_name or '未知'}` INSERT 且未获取生产表行数，保守定 22:00"
        return item

    if item.stmt_type == "ALTER_TABLE":
        if tbl_low in created_set:
            item.risk_level = "LOW"
            item.risk_reason = f"修改同批次新建表 `{item.table_name}`"
            return item
        ok_add, add_reason = _inspect_alter_clauses_low_risk(item.sql)
        if not ok_add:
            item.risk_level = "HIGH"
            item.risk_reason = f"ALTER TABLE `{item.table_name}` {add_reason}，选 22:00 定时"
            return item
        if not row_counter or not item.table_name:
            item.risk_level = "HIGH"
            item.risk_reason = f"ALTER TABLE `{item.table_name}` 未配置生产表行数探测器，保守定 22:00"
            return item
        counts = {}
        for env_k in item.target_envs:
            counts[env_k] = row_counter(env_k, item.schema_name, item.table_name)
        item.table_rows = counts
        if all(v is not None and v < small_table_max_rows for v in counts.values()):
            rows_desc = ", ".join(f"{k}={v:,}" for k, v in counts.items() if v is not None)
            item.risk_level = "LOW"
            item.risk_reason = (
                f"ALTER TABLE `{item.table_name}` {add_reason}，且生产表行数 {rows_desc} < {small_table_max_rows:,}"
            )
            return item
        rows_desc = ", ".join(
            f"{k}={v:,}" if v is not None else f"{k}=查询失败"
            for k, v in counts.items()
        )
        item.risk_level = "HIGH"
        item.risk_reason = (
            f"ALTER TABLE `{item.table_name}` 生产表行数 {rows_desc}（阈值 {small_table_max_rows:,}），避峰定 22:00"
        )
        return item

    # UPDATE / DELETE / DROP_TABLE / OTHER
    item.risk_level = "HIGH"
    item.risk_reason = (
        f"{item.stmt_type} `{item.table_name or '语句'}` 涉及存量数据变更或高危操作，选 22:00 定时"
    )
    return item


def compute_next_schedule_time(
    now: Optional[datetime] = None,
    *,
    hour: int = 22,
    minute: int = 0,
    cutoff_lead_minutes: int = 5,
) -> Tuple[int, str]:
    """计算晚上 22:00 左右定时执行的毫秒时间戳与可读字符串。
    若当前时间距离当天 22:00 不足 cutoff_lead_minutes（如 >= 21:55），顺延至次日 22:00。
    """
    cur = now or datetime.now().astimezone()
    if cur.tzinfo is None:
        cur = cur.astimezone()
    target = cur.replace(hour=hour, minute=minute, second=0, microsecond=0)
    if cur >= target - timedelta(minutes=max(1, cutoff_lead_minutes)):
        target = target + timedelta(days=1)
    ms = int(target.timestamp() * 1000)
    return ms, target.strftime("%Y-%m-%d %H:%M:%S")


def _infer_target_envs_from_hint(hint_text: str) -> Optional[List[str]]:
    """根据说明文本推断目标环境列表；返回 None 表示明确仅测试环境（应跳过）。"""
    txt = (hint_text or "").strip()
    low = txt.lower()
    has_ep = bool(re.search(r"亿品|(?<![a-z0-9])ep(?![a-z0-9])", low))
    has_mx = bool(re.search(r"梦旋|梦璇|(?<![a-z0-9])mx(?![a-z0-9])", low))
    has_both = bool(re.search(r"两库|双库|两个库|全部生产", txt))
    has_test_only = bool(
        re.search(r"测试库|仅测试|只跑测试|ep_trade_test", low)
        and not (has_ep or has_mx or has_both or "生产" in txt)
    )
    if has_test_only:
        return None
    if has_both or (has_ep and has_mx):
        return [ENV_EP, ENV_MX]
    if has_ep and not has_mx:
        return [ENV_EP]
    if has_mx and not has_ep:
        return [ENV_MX]
    return [ENV_EP, ENV_MX]


def _split_zentao_bracket_sections(note_text: str) -> Dict[str, str]:
    """按行首 `【章节名】` 切分禅道交付备注。"""
    sections: Dict[str, List[str]] = {}
    cur_key = ""
    for raw_line in (note_text or "").replace("\r\n", "\n").splitlines():
        m = re.match(r"^\s*【([^】]+)】\s*(.*)$", raw_line)
        if m:
            cur_key = m.group(1).strip()
            sections.setdefault(cur_key, [])
            rest = m.group(2).strip()
            if rest:
                sections[cur_key].append(rest)
        elif cur_key:
            sections[cur_key].append(raw_line)
    return {k: "\n".join(v).strip() for k, v in sections.items()}


def _parse_sql_blocks_from_zentao_section(
    section_body: str, *, default_schema: str
) -> List[SqlItem]:
    body = (section_body or "").strip()
    if not body:
        return []
    if re.sub(r"[。.;；\s]+", "", body) in ("无", "暂无", "无需执行", "无需执行SQL", "无SQL"):
        return []

    # 剥离 Markdown 围栏符号 ```sql / ```，保留行结构按 `用途：` 分块
    lines = body.splitlines()
    blocks: List[Tuple[str, str, List[str]]] = []  # (purpose, exec_hint, sql_lines)
    cur_purpose = ""
    cur_hint = ""
    cur_sql_lines: List[str] = []

    def _flush() -> None:
        nonlocal cur_purpose, cur_hint, cur_sql_lines
        raw_sql = "\n".join(cur_sql_lines).strip()
        if raw_sql:
            blocks.append((cur_purpose, cur_hint, list(cur_sql_lines)))
        cur_sql_lines = []

    for ln in lines:
        stripped = ln.strip()
        if stripped.startswith("```"):
            continue
        m_purp = re.match(r"^(?:[-*+]\s*|\d+[.、)）]\s*)?用途\s*[:：]\s*(.*)$", stripped)
        if m_purp:
            _flush()
            cur_purpose = m_purp.group(1).strip()
            cur_hint = ""
            continue
        m_hint = re.match(
            r"^(?:[-*+]\s*)?(?:执行说明|执行环境|目标库|说明)\s*[:：]\s*(.*)$",
            stripped,
        )
        if m_hint and not cur_sql_lines:
            cur_hint = (cur_hint + " " + m_hint.group(1).strip()).strip()
            continue
        if re.match(r"^(?:回退|回滚|回退方案|回退SQL)\s*[:：]", stripped, re.IGNORECASE):
            # 跳过禅道备注中显式写的“回退：ALTER TABLE ... DROP ...”说明行
            continue
        cur_sql_lines.append(ln)

    _flush()

    items: List[SqlItem] = []
    for purpose, exec_hint, sql_lines in blocks:
        envs = _infer_target_envs_from_hint(f"{purpose} {exec_hint}")
        if envs is None:
            continue
        stmts = split_sql_statements("\n".join(sql_lines))
        for st in stmts:
            st_type, sch, tbl = parse_stmt_type_and_table(
                st, default_schema=default_schema
            )
            items.append(
                SqlItem(
                    sql=st,
                    stmt_type=st_type,
                    table_name=tbl,
                    schema_name=sch,
                    target_envs=list(envs),
                    source="zentao_note",
                    purpose=purpose,
                )
            )
    return items


def _extract_non_sql_todos(
    sections: Dict[str, str], trigger_message: str = ""
) -> List[str]:
    """提取除执行 SQL 以外的上线人工待办（授权、角色绑定、XXL-JOB 定时任务、配置变更等）。"""
    todos: List[str] = []
    manual_sec = ""
    for k, v in sections.items():
        if "需人工处理" in k or "人工处理" in k or "上线注意" in k:
            manual_sec = v
            break

    if manual_sec:
        for raw_ln in manual_sec.splitlines():
            ln = re.sub(r"^\s*(?:\d+[.、)）]|[-*+])\s*", "", raw_ln).strip()
            if not ln:
                continue
            # 跳过如“配置 / 定时任务：无。”、“无”、“暂无”
            after_colon = re.split(r"[:：]", ln, maxsplit=1)
            if len(after_colon) == 2 and re.sub(
                r"[。.;；\s]+", "", after_colon[1]
            ) in ("无", "暂无", "不需要", "无需处理"):
                continue
            if re.sub(r"[。.;；\s]+", "", ln) in ("无", "暂无", "无需人工处理"):
                continue
            # 跳过纯“执行 SQL：...”条目
            if re.match(r"^执行\s*SQL\s*[:：]", ln, re.IGNORECASE):
                continue
            todos.append(ln)

    # 检查测试在钉钉群通知里附带的提醒（如 `提到master++定时任务 每天凌晨1点 执行一次`）
    trig = (trigger_message or "").strip()
    if trig:
        if re.search(r"定时任务|xxl[-_]?job|nacos|刷数据|修数|配置|权限|授权", trig, re.IGNORECASE):
            cleaned_trig = re.sub(r"https?://\S+", "", trig).strip()
            cleaned_trig = re.sub(r"\s+", " ", cleaned_trig)
            if cleaned_trig:
                todos.append(f"测试群消息附带提醒：{cleaned_trig}")

    return todos


def _scan_sql_pending_dir(
    sql_pending_dir: Optional[Path],
    *,
    default_schema: str,
) -> Tuple[List[SqlItem], List[str]]:
    """扫描工作区 `sql/pending/` 下的生产 SQL 文件，返回 (items, skipped_relative_paths)。"""
    if not sql_pending_dir or not sql_pending_dir.is_dir():
        return [], []

    found_items: List[SqlItem] = []
    skipped: List[str] = []
    root = sql_pending_dir.resolve()

    for fp in sorted(root.rglob("*.sql")):
        if not fp.is_file():
            continue
        try:
            rel = fp.resolve().relative_to(root)
        except Exception:
            continue
        rel_str = rel.as_posix()
        parent_parts_low = {p.lower() for p in rel.parts[:-1]}
        if parent_parts_low & EXCLUDED_SQL_DIR_NAMES:
            skipped.append(rel_str)
            continue
        if EXCLUDED_SQL_FILENAME_RE.search(fp.stem):
            skipped.append(rel_str)
            continue

        raw = fp.read_text(encoding="utf-8", errors="replace")
        # 提取文件头连续 `--` 注释用于判断环境与用途
        header_comments: List[str] = []
        for ln in raw.splitlines():
            s_ln = ln.strip()
            if not s_ln:
                if header_comments:
                    break
                continue
            if s_ln.startswith("--"):
                header_comments.append(s_ln.lstrip("-").strip())
            else:
                break
        header_hint = " ".join(header_comments)
        envs = _infer_target_envs_from_hint(f"{rel_str} {header_hint}")
        if envs is None:
            skipped.append(rel_str)
            continue

        stmts = split_sql_statements(raw)
        if not stmts:
            skipped.append(rel_str)
            continue

        purpose = header_comments[0][:80] if header_comments else fp.name
        for st in stmts:
            st_type, sch, tbl = parse_stmt_type_and_table(
                st, default_schema=default_schema
            )
            found_items.append(
                SqlItem(
                    sql=st,
                    stmt_type=st_type,
                    table_name=tbl,
                    schema_name=sch,
                    target_envs=list(envs),
                    source=f"sql/pending/{rel_str}",
                    purpose=purpose,
                )
            )

    return found_items, skipped


def build_sql_release_plan(
    *,
    zentao_note_text: str = "",
    sql_pending_dir: Optional[Path] = None,
    trigger_message: str = "",
    row_counter: Optional[RowCounterFn] = None,
    now: Optional[datetime] = None,
    small_table_max_rows: int = 100_000,
    schedule_hour: int = 22,
    schedule_minute: int = 0,
    default_schema: str = "trade_online",
    safe_insert_patterns: Sequence[str] = DEFAULT_SAFE_INSERT_TABLE_PATTERNS,
) -> SqlReleasePlan:
    """提取生产上线 SQL 并完成业务影响分级与执行时间编排。"""
    sections = _split_zentao_bracket_sections(zentao_note_text)
    sql_section = ""
    for k, v in sections.items():
        if "相关SQL" in k.replace(" ", "") or k.strip().upper() == "SQL":
            sql_section = v
            break

    note_items = _parse_sql_blocks_from_zentao_section(
        sql_section, default_schema=default_schema
    )
    dir_items, skipped_files = _scan_sql_pending_dir(
        sql_pending_dir, default_schema=default_schema
    )
    non_sql_todos = _extract_non_sql_todos(sections, trigger_message=trigger_message)
    warnings: List[str] = []

    if note_items:
        selected = note_items
        note_fps = {_normalize_sql_fingerprint(it.sql) for it in note_items}
        extra_sources = sorted(
            {
                it.source
                for it in dir_items
                if _normalize_sql_fingerprint(it.sql) not in note_fps
            }
        )
        if extra_sources:
            warnings.append(
                "工作区存在未写入禅道【相关SQL】的脚本（已以禅道定稿备注为准跳过，请核对是否废弃）："
                + ", ".join(extra_sources)
            )
    else:
        # 若禅道备注中显式写了【相关SQL】无，则不从 sql/pending 误捞旧草稿
        explicit_no_sql = bool(
            sql_section
            and re.sub(r"[。.;；\s]+", "", sql_section)
            in ("无", "暂无", "无需执行", "无需执行SQL", "无SQL")
        )
        if explicit_no_sql:
            selected = []
            if dir_items:
                warnings.append(
                    "禅道【相关SQL】已明确标“无”，工作区残留脚本未自动提单："
                    + ", ".join(sorted({it.source for it in dir_items}))
                )
        else:
            selected = dir_items

    # 按同环境 + SQL 指纹去重
    deduped: List[SqlItem] = []
    seen_fp_by_item: Dict[str, SqlItem] = {}
    for it in selected:
        fp = _normalize_sql_fingerprint(it.sql)
        if fp in seen_fp_by_item:
            existing = seen_fp_by_item[fp]
            for e in it.target_envs:
                if e not in existing.target_envs:
                    existing.target_envs.append(e)
            continue
        seen_fp_by_item[fp] = it
        deduped.append(it)

    created_tables = {
        it.table_name.lower()
        for it in deduped
        if it.stmt_type == "CREATE_TABLE" and it.table_name
    }
    for it in deduped:
        classify_sql_item(
            it,
            row_counter=row_counter,
            small_table_max_rows=small_table_max_rows,
            safe_insert_patterns=safe_insert_patterns,
            newly_created_tables=created_tables,
        )

    plan = SqlReleasePlan(
        items=deduped,
        non_sql_todos=non_sql_todos,
        skipped_files=skipped_files,
        warnings=warnings,
    )
    if not deduped:
        plan.execution_strategy = "NONE"
        return plan

    if any(it.risk_level != "LOW" for it in deduped):
        plan.execution_strategy = "TIMER"
        ms, ts_str = compute_next_schedule_time(
            now, hour=schedule_hour, minute=schedule_minute
        )
        plan.scheduled_time_ms = ms
        plan.scheduled_time_str = ts_str
    else:
        plan.execution_strategy = "AUTO"

    return plan
