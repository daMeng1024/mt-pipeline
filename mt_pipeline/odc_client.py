"""OceanBase Developer Center (ODC 4.4.x) 数据库变更工单客户端（纯标准库，零额外依赖）。

支持能力：
1. `GET /api/v2/encryption/publicKey` + 纯 Python ASN.1 SPKI 解析与 RSA PKCS#1 v1.5 密码加密；
2. `POST /api/v2/iam/login` 会话登录，自动维护 Cookie 与 `X-XSRF-TOKEN` 请求头，全程直连绕过系统代理；
3. `GET /api/v2/database/databases` 按配置自动解析亿品(ep)与梦旋(mx)生产库 `databaseId` / `projectId`；
4. `POST /api/v2/flow/flowInstances/` 提交单库变更(`ASYNC`)或多库变更(`MULTIPLE_ASYNC`)工单，
   支持 `AUTO`（立即执行）与 `TIMER`（晚上 22:00 毫秒时间戳定时执行）；
5. CLI 只读自检入口：`uv run python -m mt_pipeline.odc_client --check`（验证账号登录与目标库匹配，不提单、不回显密码）。
"""

from __future__ import annotations

import argparse
import base64
import http.cookiejar
import json
import os
import re
import ssl
import sys
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Sequence, Tuple

from mt_pipeline.sql_risk import ENV_EP, ENV_LABELS, ENV_MX, SqlReleasePlan


# ODC 官方 FlowStatus 的全部取值，按“还会变化 / 走完 / 未成功”分三类。提单防重、轮询、通知和页面都引用这里。
# CANCELED、EXPIRED、TERMINATED、APPROVED 不在官方枚举内，保留用于兼容旧版本。
IN_FLIGHT_STATUSES = {
    "CREATED": "已创建", "APPROVING": "审核中", "APPROVED": "已通过审核", "WAIT_FOR_EXECUTION": "等待执行",
    "WAIT_FOR_CONFIRM": "等待人工确认", "EXECUTING": "执行中", "ROLLBACKING": "回滚中",
}
SUCCEEDED_STATUSES = {"EXECUTION_SUCCEEDED": "执行成功", "COMPLETED": "已完成"}
FAILED_STATUSES = {
    "EXECUTION_FAILED": "执行失败", "EXECUTION_ABNORMAL": "执行异常", "EXECUTION_EXPIRED": "执行超时",
    "REJECTED": "审批驳回", "APPROVAL_EXPIRED": "审批超时", "WAIT_FOR_EXECUTION_EXPIRED": "等待执行超时",
    "PRE_CHECK_FAILED": "预检查失败", "ROLLBACK_SUCCEEDED": "已回滚", "ROLLBACK_FAILED": "回滚失败",
    "CANCELLED": "已取消", "CANCELED": "已取消", "EXPIRED": "已过期", "TERMINATED": "已终止",
}
TERMINAL_STATUSES = {**SUCCEEDED_STATUSES, **FAILED_STATUSES}
STATUS_LABELS = {**IN_FLIGHT_STATUSES, **TERMINAL_STATUSES}


def status_label(status: str) -> str:
    return STATUS_LABELS.get(status, status)


class OdcError(RuntimeError):
    pass


@dataclass
class ResolvedOdcDatabase:
    env_key: str
    database_id: int
    database_name: str
    datasource_name: str = ""
    project_id: Optional[int] = None
    project_name: str = ""
    environment_name: str = ""


@dataclass
class OdcTicketResult:
    env_keys: List[str]
    flow_instance_ids: List[int]
    task_type: str  # ASYNC | MULTIPLE_ASYNC
    execution_strategy: str  # AUTO | TIMER
    scheduled_time_str: str
    database_summary: str
    ticket_urls: List[str]


# ==================== 纯标准库 RSA PKCS#1 v1.5 公钥加密 ====================


def _read_der_tlv(data: bytes, offset: int) -> Tuple[int, bytes, int]:
    """读取一个 ASN.1 DER (tag, value, next_offset)。"""
    if offset >= len(data):
        raise OdcError("公钥 ASN.1 DER 数据截断")
    tag = data[offset]
    offset += 1
    if offset >= len(data):
        raise OdcError("公钥 ASN.1 DER 长度字节缺失")
    first_len = data[offset]
    offset += 1
    if first_len & 0x80 == 0:
        length = first_len
    else:
        num_bytes = first_len & 0x7F
        if num_bytes == 0 or num_bytes > 4 or offset + num_bytes > len(data):
            raise OdcError("公钥 ASN.1 DER 长度编码非法")
        length = int.from_bytes(data[offset : offset + num_bytes], "big")
        offset += num_bytes
    if offset + length > len(data):
        raise OdcError("公钥 ASN.1 DER 内容超出边界")
    val = data[offset : offset + length]
    return tag, val, offset + length


def parse_spki_rsa_public_key(public_key_b64_or_pem: str) -> Tuple[int, int]:
    """解析 X.509 SubjectPublicKeyInfo（或 PKCS#1 RSAPublicKey）Base64/PEM，返回 (modulus_n, exponent_e)。"""
    lines = [
        ln.strip()
        for ln in (public_key_b64_or_pem or "").strip().splitlines()
        if ln.strip() and not ln.strip().startswith("-----")
    ]
    b64_clean = "".join(lines)
    if not b64_clean:
        raise OdcError("RSA 公钥为空")
    try:
        der = base64.b64decode(b64_clean)
    except Exception as exc:
        raise OdcError("RSA 公钥 Base64 解码失败") from exc

    tag, seq_body, _ = _read_der_tlv(der, 0)
    if tag != 0x30:
        raise OdcError(f"RSA 公钥外层不是 SEQUENCE (tag=0x{tag:02x})")

    t1, v1, next_off = _read_der_tlv(seq_body, 0)
    if t1 == 0x02:
        # 直接是 PKCS#1 RSAPublicKey: SEQUENCE { INTEGER n, INTEGER e }
        t2, v2, _ = _read_der_tlv(seq_body, next_off)
        if t2 != 0x02:
            raise OdcError("PKCS#1 公钥缺少 exponent INTEGER")
        return int.from_bytes(v1, "big"), int.from_bytes(v2, "big")

    # X.509 SPKI: SEQUENCE { AlgorithmIdentifier(SEQUENCE), subjectPublicKey(BIT STRING) }
    t_bs, v_bs, _ = _read_der_tlv(seq_body, next_off)
    if t_bs != 0x03 or len(v_bs) < 2:
        raise OdcError("SPKI 公钥缺少 BIT STRING")
    unused_bits = v_bs[0]
    if unused_bits != 0:
        raise OdcError(f"不支持非整字节对齐的公钥 BIT STRING (unused={unused_bits})")
    inner_der = v_bs[1:]
    t_in, inner_seq, _ = _read_der_tlv(inner_der, 0)
    if t_in != 0x30:
        raise OdcError("SPKI BIT STRING 内部不是 RSAPublicKey SEQUENCE")
    tn, vn, off_e = _read_der_tlv(inner_seq, 0)
    te, ve, _ = _read_der_tlv(inner_seq, off_e)
    if tn != 0x02 or te != 0x02:
        raise OdcError("RSAPublicKey 内部缺少 modulus/exponent INTEGER")
    n = int.from_bytes(vn, "big")
    e = int.from_bytes(ve, "big")
    if n <= 0 or e <= 0:
        raise OdcError("RSA 公钥参数非法")
    return n, e


def rsa_encrypt_pkcs1_v15(plaintext: str, public_key_b64: str) -> str:
    """使用 RSA PKCS#1 v1.5 加密字符串并返回 Base64（与 ODC 前端 JSEncrypt 完全一致）。"""
    if not public_key_b64 or not public_key_b64.strip():
        return plaintext
    n, e = parse_spki_rsa_public_key(public_key_b64)
    k = (n.bit_length() + 7) // 8
    msg = plaintext.encode("utf-8")
    ps_len = k - len(msg) - 3
    if ps_len < 8:
        raise OdcError(f"密码长度超出 RSA 密钥容量 (key_bytes={k})")

    ps = bytearray()
    while len(ps) < ps_len:
        chunk = os.urandom(ps_len - len(ps) + 8)
        for b in chunk:
            if b != 0:
                ps.append(b)
                if len(ps) == ps_len:
                    break

    em = b"\x00\x02" + bytes(ps) + b"\x00" + msg
    m_int = int.from_bytes(em, "big")
    c_int = pow(m_int, e, n)
    c_bytes = c_int.to_bytes(k, "big")
    return base64.b64encode(c_bytes).decode("ascii")


# ==================== ODC HTTP 客户端 ====================


class OdcClient:
    def __init__(
        self,
        *,
        base_url: str,
        username: str,
        password: str,
        verify_ssl: bool = False,
        timeout_sec: int = 25,
    ) -> None:
        self.base_url = (base_url or "").strip().rstrip("/")
        if self.base_url.endswith("/#/task"):
            self.base_url = self.base_url[: -len("/#/task")]
        elif "/#" in self.base_url:
            self.base_url = self.base_url.split("/#", 1)[0].rstrip("/")
        self.username = (username or "").strip()
        self._password = password or ""
        self.timeout_sec = timeout_sec
        self._logged_in = False
        self._organization_id: Optional[int] = None

        self._cookie_jar = http.cookiejar.CookieJar()
        if verify_ssl:
            ssl_ctx = ssl.create_default_context()
        else:
            ssl_ctx = ssl._create_unverified_context()

        # 显式传空 ProxyHandler({})，确保内网 odc.epean.cn 绝不经过本地代理
        self._opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({}),
            urllib.request.HTTPSHandler(context=ssl_ctx),
            urllib.request.HTTPCookieProcessor(self._cookie_jar),
        )

    def _xsrf_token(self) -> str:
        for ck in self._cookie_jar:
            if ck.name.upper() in ("XSRF-TOKEN", "ODC-XSRF-TOKEN") and ck.value:
                return urllib.parse.unquote(ck.value)
        return ""

    def _request_json(
        self,
        method: str,
        path: str,
        *,
        params: Optional[Dict[str, Any]] = None,
        json_body: Optional[Dict[str, Any]] = None,
        form_body: Optional[Dict[str, str]] = None,
        retry_auth: bool = True,
    ) -> Dict[str, Any]:
        if not self.base_url:
            raise OdcError("未配置 odc.base_url")
        merged_params: Dict[str, Any] = dict(params or {})
        if (
            self._organization_id is not None
            and "currentOrganizationId" not in merged_params
            and path
            not in (
                "/api/v2/encryption/publicKey",
                "/api/v2/iam/login",
                "/api/v2/iam/users/me/organizations",
            )
        ):
            merged_params["currentOrganizationId"] = self._organization_id

        url = f"{self.base_url}{path}"
        if merged_params:
            qs = urllib.parse.urlencode(
                {k: v for k, v in merged_params.items() if v is not None}
            )
            if qs:
                url = f"{url}{'&' if '?' in url else '?'}{qs}"

        headers: Dict[str, str] = {
            "Accept": "application/json",
            "User-Agent": "mt-pipeline-odc-client/1.0",
        }
        xsrf = self._xsrf_token()
        if xsrf:
            headers["X-XSRF-TOKEN"] = xsrf

        raw_data: Optional[bytes] = None
        if json_body is not None:
            raw_data = json.dumps(json_body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json; charset=utf-8"
        elif form_body is not None:
            raw_data = urllib.parse.urlencode(form_body).encode("utf-8")
            headers["Content-Type"] = "application/x-www-form-urlencoded"

        req = urllib.request.Request(
            url, data=raw_data, headers=headers, method=method.upper()
        )
        status_code = 200
        text = ""
        try:
            with self._opener.open(req, timeout=self.timeout_sec) as resp:
                status_code = resp.getcode() or 200
                text = resp.read().decode("utf-8", errors="replace")
        except urllib.error.HTTPError as exc:
            status_code = exc.code
            text = exc.read().decode("utf-8", errors="replace")
            if status_code == 401 and retry_auth and path != "/api/v2/iam/login":
                self._logged_in = False
                self.login()
                return self._request_json(
                    method,
                    path,
                    params=params,
                    json_body=json_body,
                    form_body=form_body,
                    retry_auth=False,
                )
        except Exception as exc:
            raise OdcError(f"请求 ODC 失败 ({method} {path}): {exc}") from exc

        parsed: Dict[str, Any] = {}
        if text.strip():
            try:
                obj = json.loads(text)
                if isinstance(obj, dict):
                    parsed = obj
            except json.JSONDecodeError as exc:
                raise OdcError(
                    f"ODC 返回非 JSON 响应 (HTTP {status_code}, {path}): {text[:180]}"
                ) from exc

        err_code = str(parsed.get("code") or parsed.get("errCode") or "")
        if (
            (status_code == 401 or err_code == "LoginExpired")
            and retry_auth
            and path != "/api/v2/iam/login"
        ):
            self._logged_in = False
            self.login()
            return self._request_json(
                method,
                path,
                params=params,
                json_body=json_body,
                form_body=form_body,
                retry_auth=False,
            )

        if status_code >= 400 or parsed.get("isError") is True or (
            parsed.get("successful") is False
        ):
            err_msg = (
                parsed.get("errMsg")
                or parsed.get("message")
                or (parsed.get("error") or {}).get("message")
                or text[:220]
            )
            raise OdcError(
                f"ODC 接口返回错误 ({method} {path}, HTTP {status_code}): {err_msg}"
            )
        return parsed

    def get_encryption_public_key(self) -> str:
        resp = self._request_json("GET", "/api/v2/encryption/publicKey", retry_auth=False)
        data = resp.get("data")
        return str(data).strip() if data else ""

    def login(self) -> Dict[str, Any]:
        """登录 ODC 并校验会话（绝不回显密码）。"""
        if not self.username or not self._password:
            raise OdcError(
                "ODC 账号或密码未配置（请在 config.yaml 的 odc.username / odc.password 中填写）"
            )
        pub_key = self.get_encryption_public_key()
        enc_pwd = (
            rsa_encrypt_pkcs1_v15(self._password, pub_key) if pub_key else self._password
        )
        resp = self._request_json(
            "POST",
            "/api/v2/iam/login",
            params={"ignoreError": "true"},
            form_body={
                "username": self.username,
                "password": enc_pwd,
            },
            retry_auth=False,
        )
        if resp.get("errCode") or resp.get("isError"):
            raise OdcError(
                f"ODC 登录失败: {resp.get('errMsg') or resp.get('message') or resp.get('errCode')}"
            )
        self._logged_in = True

        # ODC 4.4.x 多组织模式要求后续 API 携带 currentOrganizationId（优先选 TEAM 团队空间）
        orgs_resp = self._request_json(
            "GET", "/api/v2/iam/users/me/organizations", retry_auth=False
        )
        orgs_data = orgs_resp.get("data")
        org_list: List[Dict[str, Any]] = []
        if isinstance(orgs_data, dict):
            org_list = [
                x for x in (orgs_data.get("contents") or []) if isinstance(x, dict)
            ]
        elif isinstance(orgs_data, list):
            org_list = [x for x in orgs_data if isinstance(x, dict)]
        if org_list:
            team_orgs = [
                o for o in org_list if str(o.get("type") or "").upper() == "TEAM"
            ]
            chosen_org = team_orgs[0] if team_orgs else org_list[0]
            if chosen_org.get("id") is not None:
                self._organization_id = int(chosen_org["id"])

        me = self._request_json("GET", "/api/v2/iam/users/me", retry_auth=False)
        return me.get("data") or {}

    def ensure_login(self) -> None:
        if not self._logged_in:
            self.login()

    def list_databases(self, *, size: int = 200) -> List[Dict[str, Any]]:
        """列出当前用户有权限的 ODC 数据库列表。"""
        self.ensure_login()
        resp = self._request_json(
            "GET",
            "/api/v2/database/databases",
            params={"page": 1, "size": size, "existed": "true"},
        )
        data = resp.get("data") or {}
        if isinstance(data, list):
            return [x for x in data if isinstance(x, dict)]
        contents = data.get("contents") or []
        return [x for x in contents if isinstance(x, dict)]

    def resolve_database(
        self,
        env_key: str,
        *,
        explicit_database_id: int = 0,
        explicit_project_id: int = 0,
        schema_name: str = "trade_online",
        keywords: Sequence[str] = (),
        cached_databases: Optional[List[Dict[str, Any]]] = None,
    ) -> ResolvedOdcDatabase:
        """按显式 database_id 或（schema_name + 数据源/项目关键词）唯一定位目标生产库。"""
        dbs = (
            cached_databases
            if cached_databases is not None
            else self.list_databases()
        )

        def _to_resolved(d: Dict[str, Any]) -> ResolvedOdcDatabase:
            ds = d.get("dataSource") or {}
            proj = d.get("project") or {}
            env_obj = d.get("environment") or {}
            pid = (
                explicit_project_id
                if explicit_project_id > 0
                else (int(proj["id"]) if proj.get("id") is not None else None)
            )
            return ResolvedOdcDatabase(
                env_key=env_key,
                database_id=int(d["id"]),
                database_name=str(d.get("name") or schema_name),
                datasource_name=str(ds.get("name") or ""),
                project_id=pid,
                project_name=str(proj.get("name") or ""),
                environment_name=str(env_obj.get("name") or ""),
            )

        if explicit_database_id > 0:
            for d in dbs:
                try:
                    if int(d.get("id") or 0) == explicit_database_id:
                        return _to_resolved(d)
                except (TypeError, ValueError):
                    continue
            return ResolvedOdcDatabase(
                env_key=env_key,
                database_id=explicit_database_id,
                database_name=schema_name,
                project_id=explicit_project_id if explicit_project_id > 0 else None,
            )

        schema_low = (schema_name or "").strip().lower()
        kw_lows = [k.strip().lower() for k in keywords if k and k.strip()]

        schema_matches: List[Dict[str, Any]] = []
        for d in dbs:
            db_name = str(d.get("name") or "").strip().lower()
            if schema_low and db_name != schema_low:
                continue
            # 排除显式标记为测试环境的库
            ds_name = str((d.get("dataSource") or {}).get("name") or "")
            proj_name = str((d.get("project") or {}).get("name") or "")
            env_name = str((d.get("environment") or {}).get("name") or "")
            haystack = f"{ds_name} {proj_name} {env_name} {d.get('alias') or ''}".lower()
            if any(t in haystack for t in ("测试", "test", "dev", "uat")) and not any(
                k in haystack for k in ("生产", "prod", "online")
            ):
                continue
            schema_matches.append(d)

        matched: List[Dict[str, Any]] = []
        for d in schema_matches:
            ds_name = str((d.get("dataSource") or {}).get("name") or "")
            proj_name = str((d.get("project") or {}).get("name") or "")
            alias = str(d.get("alias") or "")
            haystack = f"{ds_name} {proj_name} {alias}".lower()
            if any(k in haystack for k in kw_lows):
                matched.append(d)

        if len(matched) == 1:
            return _to_resolved(matched[0])

        candidates_desc = "; ".join(
            f"id={d.get('id')} 库={d.get('name')} 数据源={(d.get('dataSource') or {}).get('name') or '-'} 项目={(d.get('project') or {}).get('name') or '-'}"
            for d in (matched or schema_matches or dbs[:15])
        )
        env_label = ENV_LABELS.get(env_key, env_key)
        if not matched:
            raise OdcError(
                f"未能在 ODC 自动匹配到【{env_label}】生产库（schema={schema_name}, keywords={list(keywords)}）。"
                f"请在 config.yaml 的 odc.targets.{env_key}.database_id 中指定准确 ID。当前可见候选库：{candidates_desc or '无'}"
            )
        raise OdcError(
            f"ODC 中【{env_label}】生产库匹配到多个候选，为安全起见拒绝盲提，请在 config.yaml 的 "
            f"odc.targets.{env_key}.database_id 指定唯一 ID：{candidates_desc}"
        )

    def ticket_web_url(self, flow_instance_id: int, task_type: str = "ASYNC") -> str:
        org_qs = (
            f"&organizationId={self._organization_id}"
            if self._organization_id is not None
            else ""
        )
        return f"{self.base_url}/#/task?taskId={flow_instance_id}&taskType={task_type}{org_qs}"

    def get_flow_instance(self, flow_id: int, *, zentao_id: str) -> Dict[str, Any]:
        """只读精确核验已登记的工单，返回通知需要的字段，避免保留工单内的 SQL 和人员资料。"""
        self.ensure_login()
        data = self._request_json("GET", f"/api/v2/flow/flowInstances/{int(flow_id)}").get("data") or {}
        status = str(data.get("status") or "").strip().upper()
        task_type = data.get("type")
        if (str(data.get("id")) != str(flow_id) or task_type not in ("ASYNC", "MULTIPLE_ASYNC")
                or not re.fullmatch(r"[A-Z][A-Z0-9_]{0,63}", status)
                or not re.search(rf"(?<!\d){re.escape(str(zentao_id))}(?!\d)", str(data.get("description") or ""))):
            raise OdcError("ODC 工单详情不完整或与本次上线不匹配")
        return dict(id=int(flow_id), status=status, url=self.ticket_web_url(int(flow_id), task_type))

    def list_recent_flow_instances(self, *, size: int = 50) -> List[Dict[str, Any]]:
        """只读取本人最近提交的变更工单，供工单页对照。单库和多库工单在同一个列表里返回。"""
        self.ensure_login()
        resp = self._request_json(
            "GET", "/api/v2/flow/flowInstances/",
            params={"page": 1, "size": size, "taskType": "ASYNC", "createdByCurrentUser": "true",
                    "approveByCurrentUser": "false", "containsAll": "false"},
        )
        rows = (resp.get("data") or {}).get("contents")
        if not isinstance(rows, list):
            raise OdcError("ODC 工单列表返回不完整")
        return [
            {
                "id": int(r["id"]), "status": str(r.get("status") or "").upper(),
                "url": self.ticket_web_url(int(r["id"]), r["type"]),
                "description": str(r.get("description") or ""),
                "strategy": r.get("executionStrategy"), "execution_ms": r.get("executionTime"),
                "create_ms": r.get("createTime"), "complete_ms": r.get("completeTime"),
            }
            for r in rows if r.get("id") and r.get("type") in ("ASYNC", "MULTIPLE_ASYNC")
        ]

    def find_related_flow_instances(
        self, zentao_id: str, *, size: int = 30, strict: bool = False
    ) -> List[Dict[str, Any]]:
        """只读检索当前用户在 ODC 中创建的与该禅道单号关联的历史/在途变更工单。"""
        zid = str(zentao_id or "").strip()
        if not zid:
            return []
        self.ensure_login()
        zid_re = re.compile(rf"(?:^|[^\d]){re.escape(zid)}(?:$|[^\d])")
        seen_ids: set[int] = set()
        matched: List[Dict[str, Any]] = []
        for ttype in ("MULTIPLE_ASYNC", "ASYNC"):
            page = 1
            contents = []
            while True:
                try:
                    resp = self._request_json(
                        "GET", "/api/v2/flow/flowInstances/",
                        params={
                            "page": page, "size": max(size, 100) if strict else size,
                            "taskType": ttype, "createdByCurrentUser": "true",
                            "approveByCurrentUser": "false", "containsAll": "false",
                        },
                    )
                except Exception:
                    if strict:
                        raise OdcError("ODC 工单查询失败，未创建工单") from None
                    break
                data = resp.get("data") or {}
                rows = data.get("contents")
                if not strict:
                    contents = rows or []
                    break
                # 提单前必须翻完全部在途和历史记录，不能把空响应或第一页当作完整记录。
                meta = data.get("page") or {}
                if (not isinstance(rows, list) or meta.get("number") != page
                        or not isinstance(meta.get("totalPages"), int)
                        or any(not isinstance(r, dict) or not r.get("id") or not r.get("status") for r in rows)):
                    raise OdcError("ODC 工单查询结果不完整，未创建工单")
                contents.extend(rows)
                if page >= meta["totalPages"]:
                    if len({r["id"] for r in contents}) != meta.get("totalElements"):
                        raise OdcError("ODC 工单列表发生变化，请重新核验")
                    break
                page += 1
            for item in contents:
                if not isinstance(item, dict) or item.get("id") is None:
                    continue
                fid = int(item["id"])
                if fid in seen_ids:
                    continue
                desc = str(item.get("description") or "")
                if not zid_re.search(desc):
                    continue
                seen_ids.add(fid)
                status = str(item.get("status") or "").upper()
                actual_type = str(item.get("type") or ttype).upper()
                matched.append(
                    {
                        "id": fid,
                        "task_type": actual_type,
                        "status": status,
                        "label": status_label(status),
                        "in_flight": status in IN_FLIGHT_STATUSES,
                        "succeeded": status in SUCCEEDED_STATUSES,
                        "description": desc,
                        "create_time": item.get("createTime"),
                        "url": self.ticket_web_url(fid, actual_type),
                    }
                )
        matched.sort(key=lambda x: int(x.get("id") or 0), reverse=True)
        return matched

    @staticmethod
    def _extract_flow_ids(resp: Dict[str, Any]) -> List[int]:
        data = resp.get("data")
        ids: List[int] = []
        if isinstance(data, dict):
            contents = data.get("contents")
            if isinstance(contents, list):
                for item in contents:
                    if isinstance(item, dict) and item.get("id") is not None:
                        try:
                            ids.append(int(item["id"]))
                        except (TypeError, ValueError):
                            pass
                    elif isinstance(item, int):
                        ids.append(item)
            elif data.get("id") is not None:
                try:
                    ids.append(int(data["id"]))
                except (TypeError, ValueError):
                    pass
        elif isinstance(data, list):
            for item in data:
                if isinstance(item, dict) and item.get("id") is not None:
                    try:
                        ids.append(int(item["id"]))
                    except (TypeError, ValueError):
                        pass
        return ids

    def create_async_ticket(
        self,
        *,
        db_target: ResolvedOdcDatabase,
        sql_content: str,
        execution_strategy: str,
        execution_time_ms: Optional[int],
        description: str,
        error_strategy: str = "ABORT",
        timeout_hours: int = 2,
        generate_rollback_plan: bool = True,
    ) -> List[int]:
        """创建单库数据库变更工单 (taskType=ASYNC)。"""
        self.ensure_login()
        payload: Dict[str, Any] = {
            "taskType": "ASYNC",
            "databaseId": db_target.database_id,
            "databaseName": db_target.database_name,
            "executionStrategy": execution_strategy,
            "description": description,
            "parameters": {
                "sqlContent": sql_content,
                "delimiter": ";",
                "errorStrategy": error_strategy,
                "timeoutMillis": max(1, int(timeout_hours)) * 3600 * 1000,
                "queryLimit": 1000,
                "retryTimes": 0,
                "generateRollbackPlan": bool(generate_rollback_plan),
            },
        }
        if db_target.project_id is not None:
            payload["projectId"] = db_target.project_id
        if execution_strategy == "TIMER":
            if not execution_time_ms:
                raise OdcError("定时执行策略(TIMER)缺少 execution_time_ms")
            payload["executionTime"] = int(execution_time_ms)

        resp = self._request_json("POST", "/api/v2/flow/flowInstances/", json_body=payload)
        return self._extract_flow_ids(resp)

    def create_multi_async_ticket(
        self,
        *,
        db_targets: Sequence[ResolvedOdcDatabase],
        sql_content: str,
        execution_strategy: str,
        execution_time_ms: Optional[int],
        description: str,
        error_strategy: str = "ABORT",
        timeout_hours: int = 2,
        generate_rollback_plan: bool = True,
    ) -> List[int]:
        """创建多库变更工单 (taskType=MULTIPLE_ASYNC，要求各目标库属于同一 projectId)。"""
        if not db_targets:
            raise OdcError("多库变更目标库为空")
        proj_ids = {t.project_id for t in db_targets}
        if len(proj_ids) != 1 or None in proj_ids:
            raise OdcError("多库变更要求所有目标库归属同一个 ODC 项目(projectId)，请改用 per_db 单库提单模式")
        project_id = next(iter(proj_ids))
        self.ensure_login()
        timeout_ms = max(1, int(timeout_hours)) * 3600 * 1000
        payload: Dict[str, Any] = {
            "taskType": "MULTIPLE_ASYNC",
            "executionStrategy": execution_strategy,
            "description": description,
            "parameters": {
                "projectId": project_id,
                "orderedDatabaseIds": [[t.database_id for t in db_targets]],
                "sqlContent": sql_content,
                "delimiter": ";",
                "errorStrategy": error_strategy,
                "autoErrorStrategy": error_strategy,
                "timeoutMillis": timeout_ms,
                "manualTimeoutMillis": timeout_ms,
                "queryLimit": 1000,
                "retryTimes": 0,
                "generateRollbackPlan": bool(generate_rollback_plan),
            },
        }
        if execution_strategy == "TIMER":
            if not execution_time_ms:
                raise OdcError("定时执行策略(TIMER)缺少 execution_time_ms")
            payload["executionTime"] = int(execution_time_ms)

        resp = self._request_json("POST", "/api/v2/flow/flowInstances/", json_body=payload)
        return self._extract_flow_ids(resp)

    def submit_sql_plan(
        self,
        plan: SqlReleasePlan,
        *,
        zentao_id: str,
        title: str,
        resolved_targets: Dict[str, ResolvedOdcDatabase],
        ticket_mode: str = "per_db",
        error_strategy: str = "ABORT",
        timeout_hours: int = 2,
        generate_rollback_plan: bool = True,
    ) -> List[OdcTicketResult]:
        """按 SqlReleasePlan 向目标生产库提交尚未执行的 ODC 工单（支持 multi_db 多库合并与 per_db 单库提单）。"""
        if not plan.has_pending_sql or plan.execution_strategy in (
            "NONE",
            "ALREADY_EXECUTED",
        ):
            return []

        envs = [e for e in plan.envs_with_sql(pending_only=True) if e in resolved_targets]
        if not envs:
            raise OdcError("存在待上线 SQL，但未配置匹配的目标生产库")

        sql_by_env = {e: plan.build_sql_for_env(e) for e in envs}
        clean_title = (title or "").strip()[:60]

        # 若配置为 multi_db 且多库 SQL 完全相同、同属一个 projectId，合并提一张多库变更单
        if (
            ticket_mode == "multi_db"
            and len(envs) > 1
            and len(set(sql_by_env.values())) == 1
            and len({resolved_targets[e].project_id for e in envs}) == 1
            and None not in {resolved_targets[e].project_id for e in envs}
        ):
            targets = [resolved_targets[e] for e in envs]
            env_names = "+".join(ENV_LABELS.get(e, e) for e in envs)
            desc = f"#{zentao_id} {clean_title} [{env_names}]".strip()
            flow_ids = self.create_multi_async_ticket(
                db_targets=targets,
                sql_content=sql_by_env[envs[0]],
                execution_strategy=plan.execution_strategy,
                execution_time_ms=plan.scheduled_time_ms,
                description=desc,
                error_strategy=error_strategy,
                timeout_hours=timeout_hours,
                generate_rollback_plan=generate_rollback_plan,
            )
            urls = [self.ticket_web_url(fid, "MULTIPLE_ASYNC") for fid in flow_ids]
            db_sum = ", ".join(
                f"{ENV_LABELS.get(t.env_key, t.env_key)}({t.datasource_name or t.database_name}#{t.database_id})"
                for t in targets
            )
            return [
                OdcTicketResult(
                    env_keys=list(envs),
                    flow_instance_ids=flow_ids,
                    task_type="MULTIPLE_ASYNC",
                    execution_strategy=plan.execution_strategy,
                    scheduled_time_str=plan.scheduled_time_str,
                    database_summary=db_sum,
                    ticket_urls=urls,
                )
            ]

        results: List[OdcTicketResult] = []
        for e in envs:
            tgt = resolved_targets[e]
            env_label = ENV_LABELS.get(e, e)
            desc = f"#{zentao_id} {clean_title} [{env_label}]".strip()
            flow_ids = self.create_async_ticket(
                db_target=tgt,
                sql_content=sql_by_env[e],
                execution_strategy=plan.execution_strategy,
                execution_time_ms=plan.scheduled_time_ms,
                description=desc,
                error_strategy=error_strategy,
                timeout_hours=timeout_hours,
                generate_rollback_plan=generate_rollback_plan,
            )
            urls = [self.ticket_web_url(fid, "ASYNC") for fid in flow_ids]
            db_sum = f"{env_label}({tgt.datasource_name or tgt.database_name}#{tgt.database_id})"
            results.append(
                OdcTicketResult(
                    env_keys=[e],
                    flow_instance_ids=flow_ids,
                    task_type="ASYNC",
                    execution_strategy=plan.execution_strategy,
                    scheduled_time_str=plan.scheduled_time_str,
                    database_summary=db_sum,
                    ticket_urls=urls,
                )
            )
        return results


def _cli_check() -> int:
    """只读验证 config.yaml 中的 ODC 登录与亿品/梦旋目标库自动解析，绝不创建任何工单。"""
    from mt_pipeline.config import load_config

    parser = argparse.ArgumentParser(description="ODC 配置与目标数据库只读自检工具")
    parser.add_argument("--config", default="config.yaml", help="配置文件路径")
    parser.add_argument("--check", action="store_true", help="执行只读连通性与库匹配检查")
    args = parser.parse_args()

    cfg = load_config(args.config)
    odc_cfg = cfg.odc
    print(f"ODC 地址: {odc_cfg.base_url}")
    print(f"ODC 开关: enabled={odc_cfg.enabled} | 提单模式: {odc_cfg.ticket_mode}")
    if not odc_cfg.username or not odc_cfg.password:
        print(
            "[未就绪] 尚未在 config.yaml 的 odc.username / odc.password 中填写凭据。"
        )
        return 1

    client = OdcClient(
        base_url=odc_cfg.base_url,
        username=odc_cfg.username,
        password=odc_cfg.password,
        verify_ssl=odc_cfg.verify_ssl,
        timeout_sec=odc_cfg.timeout_sec,
    )
    me = client.login()
    print(
        f"[登录成功] 当前 ODC 用户: {me.get('accountName') or me.get('name') or odc_cfg.username} "
        f"(id={me.get('id')}, organizationId={client._organization_id})"
    )
    dbs = client.list_databases()
    print(f"[权限数据库] 共查询到 {len(dbs)} 个可见数据库：")
    for d in dbs[:30]:
        ds = (d.get("dataSource") or {}).get("name") or "-"
        proj = (d.get("project") or {}).get("name") or "-"
        proj_id = (d.get("project") or {}).get("id") or "-"
        env_n = (d.get("environment") or {}).get("name") or "-"
        print(
            f"  - database_id={d.get('id')} | 库名={d.get('name')} | 数据源={ds} | 项目={proj}(#{proj_id}) | 环境={env_n}"
        )

    for env_key in (ENV_EP, ENV_MX):
        t_cfg = odc_cfg.targets.get(env_key)
        if not t_cfg or not t_cfg.enabled:
            print(f"[目标跳过] {ENV_LABELS.get(env_key, env_key)} ({env_key}): enabled=False")
            continue
        try:
            resolved = client.resolve_database(
                env_key,
                explicit_database_id=t_cfg.database_id,
                explicit_project_id=t_cfg.project_id,
                schema_name=t_cfg.schema_name,
                keywords=t_cfg.keywords,
                cached_databases=dbs,
            )
            print(
                f"[匹配成功] {ENV_LABELS.get(env_key, env_key)} ({env_key}) -> "
                f"database_id={resolved.database_id}, 库={resolved.database_name}, "
                f"数据源={resolved.datasource_name}, 项目={resolved.project_name}(#{resolved.project_id})"
            )
        except OdcError as exc:
            print(f"[匹配待定] {exc}")
            return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(_cli_check())
