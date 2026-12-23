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
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Set, Tuple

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
# (env_key, database_name, readonly_select_sql) -> Optional[List[Dict[str, Any]]]
ProdQueryFn = Callable[[str, str, str], Optional[List[Dict[str, Any]]]]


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
    executed_envs: Dict[str, str] = field(default_factory=dict)  # env_key -> 生产已执行核验证据
    partial_conflict_envs: Dict[str, str] = field(default_factory=dict)  # env_key -> 半截生效冲突告警

    @property
    def is_ddl(self) -> bool:
        return self.stmt_type in ("CREATE_TABLE", "ALTER_TABLE", "DROP_TABLE")

    @property
    def pending_envs(self) -> List[str]:
        return [e for e in self.target_envs if e not in self.executed_envs]

    @property
    def is_fully_executed(self) -> bool:
        return len(self.target_envs) > 0 and len(self.pending_envs) == 0


@dataclass
class SqlReleasePlan:
    items: List[SqlItem] = field(default_factory=list)
    execution_strategy: str = "NONE"  # NONE | ALREADY_EXECUTED | AUTO | TIMER
    scheduled_time_ms: Optional[int] = None
    scheduled_time_str: str = ""
    non_sql_todos: List[str] = field(default_factory=list)
    skipped_files: List[str] = field(default_factory=list)
    warnings: List[str] = field(default_factory=list)

    @property
    def has_sql(self) -> bool:
        return len(self.items) > 0

    @property
    def has_pending_sql(self) -> bool:
        return any(len(it.pending_envs) > 0 for it in self.items)

    @property
    def all_executed_in_prod(self) -> bool:
        return self.has_sql and not self.has_pending_sql

    def partial_conflicts(self) -> List[str]:
        msgs: List[str] = []
        for it in self.items:
            for env_k, reason in it.partial_conflict_envs.items():
                msgs.append(
                    f"[{ENV_LABELS.get(env_k, env_k)}] `{it.stmt_type}` `{it.table_name}`: {reason}"
                )
        return msgs

    def envs_with_sql(self, *, pending_only: bool = True) -> List[str]:
        present: List[str] = []
        for env_key in ALL_PROD_ENVS:
            if any(
                env_key in (it.pending_envs if pending_only else it.target_envs)
                for it in self.items
            ):
                present.append(env_key)
        return present

    def build_sql_for_env(self, env_key: str, *, pending_only: bool = True) -> str:
        """按 DDL 在前、DML 在后的稳定顺序拼接指定生产环境尚未执行的 SQL 脚本。"""
        indexed = [
            (idx, it)
            for idx, it in enumerate(self.items)
            if env_key in (it.pending_envs if pending_only else it.target_envs)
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


def make_ep_mysql_query_runner(
    *,
    ep_mysql_script: str | Path = "/home/epean/code/epean/epean-skills/skills/ep-mysql-search/scripts/ep_mysql_search.py",
    python_cmd: Optional[List[str]] = None,
    timeout_sec: int = 15,
) -> ProdQueryFn:
    """构造基于 ep-mysql-search 只读脚本的通用生产只读查询函数（带单次运行内存缓存）。"""
    script_path = Path(ep_mysql_script).expanduser()
    cache: Dict[Tuple[str, str, str], Optional[List[Dict[str, Any]]]] = {}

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

    def _run_query(
        env_key: str, database: str, readonly_sql: str
    ) -> Optional[List[Dict[str, Any]]]:
        q_clean = (readonly_sql or "").strip().rstrip(";").strip()
        key = (env_key, (database or "").lower(), q_clean)
        if key in cache:
            return cache[key]
        if not script_path.is_file() or not q_clean:
            cache[key] = None
            return None
        env_label = ENV_LABELS.get(env_key, env_key)
        cmd = [
            *base_py,
            str(script_path),
            "--env",
            env_label,
            "--database",
            database or "information_schema",
            "--sql",
            q_clean,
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
            rows = data.get("rows")
            if not isinstance(rows, list):
                cache[key] = None
                return None
            parsed_rows = [r for r in rows if isinstance(r, dict)]
            cache[key] = parsed_rows
            return parsed_rows
        except Exception:
            cache[key] = None
            return None

    _run_query.clear_cache = cache.clear
    return _run_query


def make_ep_mysql_row_counter(
    *,
    ep_mysql_script: str | Path = "/home/epean/code/epean/epean-skills/skills/ep-mysql-search/scripts/ep_mysql_search.py",
    python_cmd: Optional[List[str]] = None,
    timeout_sec: int = 15,
    query_runner: Optional[ProdQueryFn] = None,
) -> RowCounterFn:
    """构造基于 ep-mysql-search 只读脚本的生产表行数查询函数（带单次运行内存缓存）。"""
    runner = query_runner or make_ep_mysql_query_runner(
        ep_mysql_script=ep_mysql_script,
        python_cmd=python_cmd,
        timeout_sec=timeout_sec,
    )

    def _query_rows(env_key: str, schema_name: str, table_name: str) -> Optional[int]:
        if not table_name:
            return None
        if not re.match(r"^[A-Za-z0-9_$]+$", schema_name) or not re.match(
            r"^[A-Za-z0-9_$]+$", table_name
        ):
            return None
        sql = (
            "SELECT TABLE_ROWS FROM information_schema.TABLES "
            f"WHERE TABLE_SCHEMA = '{schema_name}' AND TABLE_NAME = '{table_name}' LIMIT 1"
        )
        rows = runner(env_key, "information_schema", sql)
        if rows is None:
            return None
        if not rows:
            return 0
        first = rows[0]
        raw_val = first.get("TABLE_ROWS")
        if raw_val is None:
            raw_val = first.get("table_rows")
        try:
            return max(0, int(raw_val)) if raw_val is not None else 0
        except (TypeError, ValueError):
            return 0

    return _query_rows


# ==================== 生产库真实 Schema / 数据已执行状态核验 ====================


def _extract_balanced_parens(text: str, open_paren_idx: int) -> Optional[Tuple[str, int]]:
    """给定 '(' 的下标，配对引号安全地返回 (括号内文本, 右括号后的下一个下标)。"""
    if open_paren_idx < 0 or open_paren_idx >= len(text) or text[open_paren_idx] != "(":
        return None
    depth = 0
    in_quote: Optional[str] = None
    i = open_paren_idx
    while i < len(text):
        ch = text[i]
        if in_quote:
            if ch == "\\" and i + 1 < len(text):
                i += 2
                continue
            if ch == in_quote and i + 1 < len(text) and text[i + 1] == in_quote:
                i += 2
                continue
            if ch == in_quote:
                in_quote = None
            i += 1
            continue
        if ch in ("'", '"', "`"):
            in_quote = ch
            i += 1
            continue
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return text[open_paren_idx + 1 : i], i + 1
        i += 1
    return None


def _split_top_level_tokens_by_comma(text: str) -> List[str]:
    """引号与括号都安全的顶层逗号切分（保留引号内原始文本）。"""
    parts: List[str] = []
    cur: List[str] = []
    depth = 0
    in_quote: Optional[str] = None
    i = 0
    while i < len(text):
        ch = text[i]
        if in_quote:
            cur.append(ch)
            if ch == "\\" and i + 1 < len(text):
                cur.append(text[i + 1])
                i += 2
                continue
            if ch == in_quote and i + 1 < len(text) and text[i + 1] == in_quote:
                cur.append(text[i + 1])
                i += 2
                continue
            if ch == in_quote:
                in_quote = None
            i += 1
            continue
        if ch in ("'", '"', "`"):
            in_quote = ch
            cur.append(ch)
            i += 1
            continue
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
        i += 1
    tail = "".join(cur).strip()
    if tail:
        parts.append(tail)
    return parts


def _is_safe_sql_literal(expr: str) -> bool:
    """判断表达式是否为纯常量字面量（单引号字符串或整数/小数，不含函数/子查询/分号）。"""
    s = (expr or "").strip()
    if not s or len(s) > 180:
        return False
    if re.match(r"^-?\d+(?:\.\d+)?$", s):
        return True
    if len(s) >= 2 and s[0] == "'" and s[-1] == "'":
        # 校验内部单引号必须都是转义过的
        inner = s[1:-1]
        cleaned = inner.replace("\\'", "").replace("''", "")
        return "'" not in cleaned
    return False


_NON_IDENTITY_COLS: Set[str] = {
    "create_time",
    "created_at",
    "gmt_create",
    "update_time",
    "updated_at",
    "gmt_modified",
    "modify_time",
    "creator",
    "creator_id",
    "create_by",
    "modifier",
    "modifier_id",
    "update_by",
    "updater",
    "sort",
    "seq",
    "status",
    "state",
    "is_deleted",
    "deleted",
    "del_flag",
    "is_built_in",
    "remark",
    "description",
    "memo",
    "version",
}


def _verify_alter_executed_in_env(
    item: SqlItem, env_k: str, prod_query: ProdQueryFn
) -> Tuple[Optional[str], Optional[str]]:
    """检查 ALTER TABLE 在指定环境是否已执行。返回 (executed_evidence, partial_conflict_warning)。"""
    sch = item.schema_name
    tbl = item.table_name
    if not re.match(r"^[A-Za-z0-9_$]+$", sch) or not re.match(r"^[A-Za-z0-9_$]+$", tbl):
        return None, None

    raw_no_semi = item.sql.strip().rstrip(";").strip()
    m = re.match(
        r"^\s*ALTER\s+TABLE\s+(?:`[^`]+`|[A-Za-z0-9_$]+)(?:\s*\.\s*(?:`[^`]+`|[A-Za-z0-9_$]+))?\s+(.*)$",
        raw_no_semi,
        re.IGNORECASE | re.DOTALL,
    )
    if not m:
        return None, None

    clauses = _split_top_level_tokens_by_comma(m.group(1).strip())
    if not clauses:
        return None, None

    add_cols: List[str] = []
    drop_cols: List[str] = []
    add_idxs: List[str] = []
    drop_idxs: List[str] = []
    modify_types: List[Tuple[str, str]] = []

    for cl in clauses:
        s_cl = cl.strip()
        # 1. ADD INDEX / UNIQUE / KEY / PRIMARY KEY
        m_add_pk = re.match(r"^ADD\s+PRIMARY\s+KEY\b", s_cl, re.IGNORECASE)
        if m_add_pk:
            add_idxs.append("PRIMARY")
            continue
        m_add_idx = re.match(
            r"^ADD\s+(?:UNIQUE\s+|FULLTEXT\s+|SPATIAL\s+)?(?:INDEX|KEY)\s+(?:IF\s+NOT\s+EXISTS\s+)?(`[^`]+`|[A-Za-z0-9_$]+)",
            s_cl,
            re.IGNORECASE,
        )
        if m_add_idx:
            add_idxs.append(m_add_idx.group(1).strip("`"))
            continue
        # 2. DROP INDEX / KEY / PRIMARY KEY
        if re.match(r"^DROP\s+PRIMARY\s+KEY\b", s_cl, re.IGNORECASE):
            drop_idxs.append("PRIMARY")
            continue
        m_drop_idx = re.match(
            r"^DROP\s+(?:INDEX|KEY)\s+(?:IF\s+EXISTS\s+)?(`[^`]+`|[A-Za-z0-9_$]+)",
            s_cl,
            re.IGNORECASE,
        )
        if m_drop_idx:
            drop_idxs.append(m_drop_idx.group(1).strip("`"))
            continue
        # 3. ADD [COLUMN] (...) 多列括号形式
        m_add_multi = re.match(r"^ADD\s+(?:COLUMN\s+)?\(", s_cl, re.IGNORECASE)
        if m_add_multi:
            p_idx = s_cl.find("(")
            bal = _extract_balanced_parens(s_cl, p_idx)
            if not bal:
                return None, None
            for inner_def in _split_top_level_tokens_by_comma(bal[0]):
                m_c = re.match(r"^(`[^`]+`|[A-Za-z0-9_$]+)\s+", inner_def.strip())
                if not m_c:
                    return None, None
                add_cols.append(m_c.group(1).strip("`"))
            continue
        # 4. ADD [COLUMN] col_name ...
        if not re.match(
            r"^ADD\s+(?:UNIQUE|INDEX|KEY|FULLTEXT|SPATIAL|PRIMARY|CONSTRAINT|FOREIGN)\b",
            s_cl,
            re.IGNORECASE,
        ):
            m_add_col = re.match(
                r"^ADD\s+(?:COLUMN\s+)?(?:IF\s+NOT\s+EXISTS\s+)?(`[^`]+`|[A-Za-z0-9_$]+)\s+",
                s_cl,
                re.IGNORECASE,
            )
            if m_add_col:
                add_cols.append(m_add_col.group(1).strip("`"))
                continue
        # 5. DROP [COLUMN] col_name
        if not re.match(
            r"^DROP\s+(?:INDEX|KEY|PRIMARY|FOREIGN|CONSTRAINT|PARTITION)\b",
            s_cl,
            re.IGNORECASE,
        ):
            m_drop_col = re.match(
                r"^DROP\s+(?:COLUMN\s+)?(?:IF\s+EXISTS\s+)?(`[^`]+`|[A-Za-z0-9_$]+)\s*$",
                s_cl,
                re.IGNORECASE,
            )
            if m_drop_col:
                drop_cols.append(m_drop_col.group(1).strip("`"))
                continue
        # 6. CHANGE [COLUMN] old_col new_col type...
        m_chg = re.match(
            r"^CHANGE\s+(?:COLUMN\s+)?(`[^`]+`|[A-Za-z0-9_$]+)\s+(`[^`]+`|[A-Za-z0-9_$]+)\s+([A-Za-z0-9_]+(?:\s*\(\s*\d+(?:\s*,\s*\d+)?\s*\))?)",
            s_cl,
            re.IGNORECASE,
        )
        if m_chg:
            old_c = m_chg.group(1).strip("`")
            new_c = m_chg.group(2).strip("`")
            t_spec = re.sub(r"\s+", "", m_chg.group(3)).lower()
            if old_c.lower() != new_c.lower():
                add_cols.append(new_c)
                drop_cols.append(old_c)
            else:
                modify_types.append((new_c, t_spec))
            continue
        # 7. MODIFY [COLUMN] col_name type...
        m_mod = re.match(
            r"^MODIFY\s+(?:COLUMN\s+)?(`[^`]+`|[A-Za-z0-9_$]+)\s+([A-Za-z0-9_]+(?:\s*\(\s*\d+(?:\s*,\s*\d+)?\s*\))?)",
            s_cl,
            re.IGNORECASE,
        )
        if m_mod:
            modify_types.append(
                (m_mod.group(1).strip("`"), re.sub(r"\s+", "", m_mod.group(2)).lower())
            )
            continue
        # 含未覆盖子句，保守不做已执行断言
        return None, None

    if not (add_cols or drop_cols or add_idxs or drop_idxs or modify_types):
        return None, None

    checks: List[Tuple[bool, str]] = []
    if add_cols or drop_cols or modify_types:
        col_rows = prod_query(
            env_k,
            "information_schema",
            f"SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = '{sch}' AND TABLE_NAME = '{tbl}'",
        )
        if not col_rows:
            # 查库失败(None)或表本身尚不存在([])
            return None, None
        existing_cols = {
            str(r.get("COLUMN_NAME") or r.get("column_name") or "").lower(): str(
                r.get("COLUMN_TYPE") or r.get("column_type") or ""
            )
            .replace(" ", "")
            .lower()
            for r in col_rows
        }
        for c in add_cols:
            checks.append((c.lower() in existing_cols, f"列 `{c}` 已存在"))
        for c in drop_cols:
            checks.append((c.lower() not in existing_cols, f"列 `{c}` 已删除"))
        for c, expected_t in modify_types:
            got_t = existing_cols.get(c.lower(), "")
            ok_t = bool(got_t) and (got_t == expected_t or got_t.startswith(expected_t))
            checks.append((ok_t, f"列 `{c}` 类型已为 `{expected_t}`"))

    if add_idxs or drop_idxs:
        idx_rows = prod_query(
            env_k,
            "information_schema",
            f"SELECT DISTINCT INDEX_NAME FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = '{sch}' AND TABLE_NAME = '{tbl}'",
        )
        if idx_rows is None:
            return None, None
        existing_idxs = {
            str(r.get("INDEX_NAME") or r.get("index_name") or "").lower()
            for r in idx_rows
        }
        for ix in add_idxs:
            checks.append((ix.lower() in existing_idxs, f"索引 `{ix}` 已存在"))
        for ix in drop_idxs:
            checks.append((ix.lower() not in existing_idxs, f"索引 `{ix}` 已删除"))

    passed = [lbl for ok, lbl in checks if ok]
    failed = [lbl for ok, lbl in checks if not ok]
    if passed and not failed:
        return "生产结构已生效（" + "、".join(passed[:5]) + "）", None
    if passed and failed:
        return None, (
            f"检测到半截生效冲突：已生效[{', '.join(passed[:3])}]，但未生效[{', '.join(failed[:3])}]"
        )
    return None, None


def _verify_insert_executed_in_env(
    item: SqlItem, env_k: str, prod_query: ProdQueryFn
) -> Optional[str]:
    sch = item.schema_name
    tbl = item.table_name
    if not re.match(r"^[A-Za-z0-9_$]+$", sch) or not re.match(r"^[A-Za-z0-9_$]+$", tbl):
        return None

    s = item.sql.strip().rstrip(";").strip()

    # 模式 A：包含 NOT EXISTS (SELECT ...) 幂等守卫的 INSERT ... SELECT
    for m_ne in re.finditer(r"\bNOT\s+EXISTS\s*\(", s, re.IGNORECASE):
        open_idx = s.find("(", m_ne.start())
        bal = _extract_balanced_parens(s, open_idx)
        if not bal:
            continue
        inner_sub = bal[0].strip()
        if re.match(r"^SELECT\b", inner_sub, re.IGNORECASE):
            rows = prod_query(
                env_k,
                sch,
                f"SELECT 1 AS hit FROM ({inner_sub}) _mt_ne_chk LIMIT 1",
            )
            if rows is not None and len(rows) >= 1:
                return f"生产表 `{tbl}` 目标数据已存在（NOT EXISTS 核验已命中）"

    # 若是 INSERT ... SELECT ... 且带 NOT EXISTS（上面子查询若引用了外层别名未独立跑通，直接跑完整 SELECT 部分）
    if re.search(r"\bNOT\s+EXISTS\s*\(", s, re.IGNORECASE):
        m_ins_sel = re.match(
            r"^\s*INSERT\s+(?:IGNORE\s+)?(?:INTO\s+)?(?:`[^`]+`|[A-Za-z0-9_$]+)(?:\s*\.\s*(?:`[^`]+`|[A-Za-z0-9_$]+))?\s*(?:\([^)]*\)\s*)?(SELECT\s+[\s\S]+)$",
            s,
            re.IGNORECASE,
        )
        if m_ins_sel:
            sel_sql = m_ins_sel.group(1).strip()
            rows = prod_query(
                env_k,
                sch,
                f"SELECT 1 AS pending_cnt FROM ({sel_sql}) _mt_ins_sel LIMIT 1",
            )
            if rows is not None and len(rows) == 0:
                return f"生产表 `{tbl}` 幂等查询返回 0 条待插入增量（已生效）"

    # 模式 B：INSERT [IGNORE] [INTO] tbl (col1, col2, ...) VALUES (v1, v2, ...), ...
    m_vals_head = re.match(
        r"^\s*INSERT\s+(?:IGNORE\s+)?(?:INTO\s+)?(?:`[^`]+`|[A-Za-z0-9_$]+)(?:\s*\.\s*(?:`[^`]+`|[A-Za-z0-9_$]+))?\s*\(",
        s,
        re.IGNORECASE,
    )
    if m_vals_head:
        col_open = s.find("(", m_vals_head.end() - 1)
        col_bal = _extract_balanced_parens(s, col_open)
        if col_bal:
            cols = [
                c.strip().strip("`").strip('"')
                for c in _split_top_level_tokens_by_comma(col_bal[0])
            ]
            rest = s[col_bal[1] :].strip()
            m_vkw = re.match(r"^(?:VALUES|VALUE)\s*", rest, re.IGNORECASE)
            if m_vkw and cols and all(re.match(r"^[A-Za-z0-9_$]+$", c) for c in cols):
                pos = m_vkw.end()
                tuples_raw: List[str] = []
                while pos < len(rest):
                    while pos < len(rest) and rest[pos] in " \t\r\n,":
                        pos += 1
                    if pos >= len(rest) or rest[pos] != "(":
                        break
                    t_bal = _extract_balanced_parens(rest, pos)
                    if not t_bal:
                        tuples_raw = []
                        break
                    tuples_raw.append(t_bal[0])
                    pos = t_bal[1]
                    # 若后面跟了 ON DUPLICATE KEY UPDATE，停止解析元组
                    rem_tail = rest[pos:].lstrip()
                    if re.match(r"^ON\s+DUPLICATE\b", rem_tail, re.IGNORECASE):
                        break

                if 1 <= len(tuples_raw) <= 20:
                    all_tuples_exist = True
                    for t_str in tuples_raw:
                        vals = _split_top_level_tokens_by_comma(t_str)
                        if len(vals) != len(cols):
                            all_tuples_exist = False
                            break
                        lit_pairs = [
                            (c, v.strip())
                            for c, v in zip(cols, vals)
                            if _is_safe_sql_literal(v)
                        ]
                        key_pairs = [
                            (c, v)
                            for c, v in lit_pairs
                            if c.lower() not in _NON_IDENTITY_COLS
                        ]
                        chosen_pairs = key_pairs or (
                            lit_pairs if len(lit_pairs) >= 2 else []
                        )
                        if not chosen_pairs:
                            all_tuples_exist = False
                            break
                        cond = " AND ".join(
                            f"`{c}` = {v}" for c, v in chosen_pairs[:6]
                        )
                        q = f"SELECT 1 AS hit FROM `{sch}`.`{tbl}` WHERE {cond} LIMIT 1"
                        rows = prod_query(env_k, sch, q)
                        if not rows:
                            all_tuples_exist = False
                            break
                    if all_tuples_exist:
                        return f"生产表 `{tbl}` 中对应记录已存在（共核验 {len(tuples_raw)} 条）"

    return None


def _verify_dml_update_or_delete_in_env(
    item: SqlItem, env_k: str, prod_query: ProdQueryFn
) -> Optional[str]:
    sch = item.schema_name
    tbl = item.table_name
    if not re.match(r"^[A-Za-z0-9_$]+$", sch) or not re.match(r"^[A-Za-z0-9_$]+$", tbl):
        return None
    s = item.sql.strip().rstrip(";").strip()

    if item.stmt_type == "DELETE":
        m_del = re.match(
            r"^\s*DELETE\s+(?:LOW_PRIORITY\s+|QUICK\s+|IGNORE\s+)*FROM\s+(?:`[^`]+`|[A-Za-z0-9_$]+)(?:\s*\.\s*(?:`[^`]+`|[A-Za-z0-9_$]+))?\s+WHERE\s+([\s\S]+)$",
            s,
            re.IGNORECASE,
        )
        if m_del:
            where_cl = m_del.group(1).strip()
            rows = prod_query(
                env_k,
                sch,
                f"SELECT 1 AS hit FROM `{sch}`.`{tbl}` WHERE {where_cl} LIMIT 1",
            )
            if rows is not None and len(rows) == 0:
                return f"生产表 `{tbl}` 中满足删除条件的数据已为 0 条"
        return None

    if item.stmt_type == "UPDATE":
        m_upd = re.match(
            r"^\s*UPDATE\s+(?:LOW_PRIORITY\s+)?(?:IGNORE\s+)?(?:`[^`]+`|[A-Za-z0-9_$]+)(?:\s*\.\s*(?:`[^`]+`|[A-Za-z0-9_$]+))?\s+SET\s+([\s\S]+?)\s+WHERE\s+([\s\S]+)$",
            s,
            re.IGNORECASE,
        )
        if m_upd:
            set_part = m_upd.group(1).strip()
            where_cl = m_upd.group(2).strip()
            assigns = _split_top_level_tokens_by_comma(set_part)
            eq_checks: List[str] = []
            for asg in assigns:
                if "=" not in asg:
                    continue
                lhs, rhs = asg.split("=", 1)
                col_n = lhs.strip().strip("`")
                val_s = rhs.strip()
                if (
                    re.match(r"^[A-Za-z0-9_$]+$", col_n)
                    and col_n.lower() not in _NON_IDENTITY_COLS
                    and _is_safe_sql_literal(val_s)
                ):
                    eq_checks.append(f"`{col_n}` <=> {val_s}")
            if eq_checks:
                all_eq = " AND ".join(eq_checks)
                diff_rows = prod_query(
                    env_k,
                    sch,
                    f"SELECT 1 AS diff_hit FROM `{sch}`.`{tbl}` WHERE ({where_cl}) AND NOT ({all_eq}) LIMIT 1",
                )
                if diff_rows is not None and len(diff_rows) == 0:
                    return f"生产表 `{tbl}` 目标条件行均已处于更新后值（待更新差异 0 条）"
    return None


def verify_sql_item_in_production(
    item: SqlItem, *, prod_query: Optional[ProdQueryFn]
) -> None:
    """只读回读各目标生产环境，标记 item.executed_envs 与 item.partial_conflict_envs。"""
    if not prod_query or not item.table_name:
        return
    sch = item.schema_name
    tbl = item.table_name
    if not re.match(r"^[A-Za-z0-9_$]+$", sch) or not re.match(r"^[A-Za-z0-9_$]+$", tbl):
        return

    for env_k in list(item.target_envs):
        if item.stmt_type == "CREATE_TABLE":
            rows = prod_query(
                env_k,
                "information_schema",
                f"SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = '{sch}' AND TABLE_NAME = '{tbl}' LIMIT 1",
            )
            if rows:
                item.executed_envs[env_k] = f"生产表 `{tbl}` 已存在"
        elif item.stmt_type == "DROP_TABLE":
            rows = prod_query(
                env_k,
                "information_schema",
                f"SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = '{sch}' AND TABLE_NAME = '{tbl}' LIMIT 1",
            )
            if rows is not None and len(rows) == 0:
                item.executed_envs[env_k] = f"生产表 `{tbl}` 已删除"
        elif item.stmt_type == "ALTER_TABLE":
            ev, warn = _verify_alter_executed_in_env(item, env_k, prod_query)
            if ev:
                item.executed_envs[env_k] = ev
            elif warn:
                item.partial_conflict_envs[env_k] = warn
        elif item.stmt_type == "INSERT":
            ev = _verify_insert_executed_in_env(item, env_k, prod_query)
            if ev:
                item.executed_envs[env_k] = ev
        elif item.stmt_type in ("UPDATE", "DELETE"):
            ev = _verify_dml_update_or_delete_in_env(item, env_k, prod_query)
            if ev:
                item.executed_envs[env_k] = ev


def classify_sql_item(
    item: SqlItem,
    *,
    row_counter: Optional[RowCounterFn] = None,
    small_table_max_rows: int = 100_000,
    safe_insert_patterns: Sequence[str] = DEFAULT_SAFE_INSERT_TABLE_PATTERNS,
    newly_created_tables: Optional[Set[str]] = None,
) -> SqlItem:
    """对单条 SqlItem 填充 risk_level、risk_reason 与 table_rows（仅针对尚未在生产执行的 pending_envs 计算）。"""
    if item.is_fully_executed:
        envs_done = "、".join(
            f"{ENV_LABELS.get(k, k)}({v})" for k, v in item.executed_envs.items()
        )
        item.risk_level = "LOW"
        item.risk_reason = f"已在生产执行生效：{envs_done}"
        return item

    active_envs = item.pending_envs or list(item.target_envs)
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
            for env_k in active_envs:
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
        for env_k in active_envs:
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


def remaining_release_todos(todos: List[str], *, has_sql: bool, managed_job: str = "") -> List[str]:
    """只去掉本次核验已接管的重复说明，混有其他操作的提醒仍保留。"""
    remaining = []
    for todo in todos:
        if has_sql and re.match(r"^数据库变更[：:]", todo) and re.search(
            r"【相关\s*SQL】|sql/pending/", todo, re.I
        ) and not re.search(r"权限|授权|角色|刷新|[配设]置|缓存|备份|手动|人工|修数|刷数据|同步|重启|另[外需]|[；;]", todo):
            continue
        if todo == managed_job:
            continue
        if todo.startswith("测试群消息附带提醒："):
            msg = re.sub(r"提(?:到)?\s*master|@\S+|[\s+，,。]", "", todo.split("：", 1)[1], flags=re.I)
            if managed_job:
                msg = msg.replace("定时任务", "")
            if has_sql:
                msg = re.sub(r"字段|DDL|DML|SQL", "", msg, flags=re.I)
            if not msg:
                continue
        remaining.append(todo)
    return remaining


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
    prod_query: Optional[ProdQueryFn] = None,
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

    non_sql_todos = remaining_release_todos(non_sql_todos, has_sql=bool(deduped))
    for it in deduped:
        verify_sql_item_in_production(it, prod_query=prod_query)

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

    pending_items = [it for it in deduped if not it.is_fully_executed]
    if not pending_items:
        plan.execution_strategy = "ALREADY_EXECUTED"
        return plan

    if any(it.risk_level != "LOW" for it in pending_items):
        plan.execution_strategy = "TIMER"
        ms, ts_str = compute_next_schedule_time(
            now, hour=schedule_hour, minute=schedule_minute
        )
        plan.scheduled_time_ms = ms
        plan.scheduled_time_str = ts_str
    else:
        plan.execution_strategy = "AUTO"

    return plan
