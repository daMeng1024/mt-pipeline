"""ODC 4.4.x 客户端单元测试：RSA PKCS#1 v1.5 OpenSSL 互操作、XSRF 会话与工单提交。"""

from __future__ import annotations

import base64
import json
import subprocess
import threading
from datetime import datetime, timezone, timedelta
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any, Dict, List

import pytest

from mt_pipeline.odc_client import (
    OdcClient,
    OdcError,
    parse_spki_rsa_public_key,
    rsa_encrypt_pkcs1_v15,
)
from mt_pipeline.sql_risk import ENV_EP, ENV_MX, SqlItem, SqlReleasePlan

TZ_CN = timezone(timedelta(hours=8))

SAMPLE_ODC_SPKI_B64 = (
    "MIGfMA0GCSqGSIb3DQEBAQUAA4GNADCBiQKBgQDJ9bfVWjuNjwZfk2mx5PbUvonC"
    "gU8inj4glOkV3/16GJo0malDpmZZh0pX+Wu/+yX6HomgYKwhstpGX8Bz3J9PcZhy"
    "VparAU3pmBQLTV/mxSfNg3ewAUMcgmAW9ShG3JdVDhMxkgWMJo3wfY2TEAZkfDn3"
    "EnEKfrKEBZNQIcpCoQIDAQAB"
)


def test_rsa_spki_parse_and_openssl_decrypt_roundtrip(tmp_path: Path) -> None:
    n, e = parse_spki_rsa_public_key(SAMPLE_ODC_SPKI_B64)
    assert e == 65537
    assert n.bit_length() == 1024

    priv_pem = tmp_path / "priv.pem"
    pub_pem = tmp_path / "pub.pem"
    subprocess.run(
        ["openssl", "genrsa", "-out", str(priv_pem), "1024"],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        ["openssl", "rsa", "-in", str(priv_pem), "-pubout", "-out", str(pub_pem)],
        check=True,
        capture_output=True,
    )
    pub_text = pub_pem.read_text(encoding="utf-8")
    secret_plain = "Sample_Odc_Pass#2026!"
    cipher_b64 = rsa_encrypt_pkcs1_v15(secret_plain, pub_text)
    cipher_bin = tmp_path / "cipher.bin"
    cipher_bin.write_bytes(base64.b64decode(cipher_b64))

    dec = subprocess.run(
        [
            "openssl",
            "pkeyutl",
            "-decrypt",
            "-inkey",
            str(priv_pem),
            "-in",
            str(cipher_bin),
        ],
        check=True,
        capture_output=True,
    )
    assert dec.stdout.decode("utf-8") == secret_plain


def test_odc_client_login_resolve_db_and_submit_tickets() -> None:
    recorded_flows: List[Dict[str, Any]] = []
    login_calls: List[Dict[str, Any]] = []

    class _MockOdcHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def _send_json(
            self, obj: Dict[str, Any], status: int = 200, set_cookies: List[str] = []
        ) -> None:
            body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            for ck in set_cookies:
                self.send_header("Set-Cookie", ck)
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            if self.path.startswith("/api/v2/encryption/publicKey"):
                self._send_json(
                    {"data": SAMPLE_ODC_SPKI_B64, "successful": True},
                    set_cookies=["XSRF-TOKEN=xsrf-test-123; Path=/"],
                )
                return
            if self.path.startswith("/api/v2/iam/users/me/organizations"):
                self._send_json(
                    {
                        "data": {"contents": [{"id": 1, "type": "TEAM", "name": "ODC_DEFAULT"}]},
                        "successful": True,
                    }
                )
                return
            if self.path.startswith("/api/v2/iam/users/me"):
                assert "currentOrganizationId=1" in self.path
                self._send_json(
                    {"data": {"id": 9, "accountName": "demo_user"}, "successful": True}
                )
                return
            if self.path.startswith("/api/v2/database/databases"):
                self._send_json(
                    {
                        "successful": True,
                        "data": {
                            "contents": [
                                {
                                    "id": 101,
                                    "name": "trade_online",
                                    "dataSource": {"name": "亿品生产OB"},
                                    "project": {"id": 5, "name": "订单生产"},
                                    "environment": {"name": "生产"},
                                },
                                {
                                    "id": 102,
                                    "name": "trade_online",
                                    "dataSource": {"name": "梦旋生产OB"},
                                    "project": {"id": 5, "name": "订单生产"},
                                    "environment": {"name": "生产"},
                                },
                                {
                                    "id": 103,
                                    "name": "trade_online",
                                    "dataSource": {"name": "亿品测试OB"},
                                    "project": {"id": 6, "name": "测试项目"},
                                    "environment": {"name": "测试"},
                                },
                            ]
                        },
                    }
                )
                return
            self._send_json({"successful": False, "errMsg": "not found"}, status=404)

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length") or "0")
            raw = self.rfile.read(length).decode("utf-8")
            xsrf_hdr = self.headers.get("X-XSRF-TOKEN") or ""
            if self.path.startswith("/api/v2/iam/login"):
                login_calls.append({"body": raw, "xsrf": xsrf_hdr})
                self._send_json(
                    {"successful": True, "httpStatus": "OK"},
                    set_cookies=["JSESSIONID=sid-abc; Path=/"],
                )
                return
            if self.path.startswith("/api/v2/flow/flowInstances/"):
                assert xsrf_hdr == "xsrf-test-123"
                payload = json.loads(raw)
                recorded_flows.append(payload)
                fid = 8000 + len(recorded_flows)
                self._send_json(
                    {"successful": True, "data": {"contents": [{"id": fid}]}}
                )
                return
            self._send_json({"successful": False}, status=404)

    server = HTTPServer(("127.0.0.1", 0), _MockOdcHandler)
    port = server.server_address[1]
    th = threading.Thread(target=server.serve_forever, daemon=True)
    th.start()
    try:
        client = OdcClient(
            base_url=f"http://127.0.0.1:{port}/#/task",
            username="demo_user",
            password="plain_password_not_sent_raw",
        )
        dbs = client.list_databases()
        assert len(login_calls) == 1
        assert login_calls[0]["xsrf"] == "xsrf-test-123"
        assert "plain_password_not_sent_raw" not in login_calls[0]["body"]

        ep_db = client.resolve_database(
            ENV_EP,
            schema_name="trade_online",
            keywords=["亿品", "ep"],
            cached_databases=dbs,
        )
        mx_db = client.resolve_database(
            ENV_MX,
            schema_name="trade_online",
            keywords=["梦旋", "mx"],
            cached_databases=dbs,
        )
        assert ep_db.database_id == 101 and ep_db.project_id == 5
        assert mx_db.database_id == 102 and mx_db.project_id == 5

        plan = SqlReleasePlan(
            items=[
                SqlItem(
                    sql="ALTER TABLE plat_order_main ADD COLUMN flag tinyint NULL;",
                    stmt_type="ALTER_TABLE",
                    table_name="plat_order_main",
                    schema_name="trade_online",
                    target_envs=[ENV_EP, ENV_MX],
                    risk_level="HIGH",
                    risk_reason="大表定22:00",
                )
            ],
            execution_strategy="TIMER",
            scheduled_time_ms=1797516000000,
            scheduled_time_str="2026-12-17 22:00:00",
        )
        res_per_db = client.submit_sql_plan(
            plan,
            zentao_id="18813",
            title="订单标记上线",
            resolved_targets={ENV_EP: ep_db, ENV_MX: mx_db},
            ticket_mode="per_db",
        )
        assert len(res_per_db) == 2
        assert recorded_flows[0]["taskType"] == "ASYNC"
        assert recorded_flows[0]["databaseId"] == 101
        assert recorded_flows[0]["executionStrategy"] == "TIMER"
        assert recorded_flows[0]["executionTime"] == 1797516000000
        assert recorded_flows[1]["databaseId"] == 102

        # 测试 multi_db 模式
        res_multi = client.submit_sql_plan(
            plan,
            zentao_id="18813",
            title="订单标记上线",
            resolved_targets={ENV_EP: ep_db, ENV_MX: mx_db},
            ticket_mode="multi_db",
        )
        assert len(res_multi) == 1
        assert recorded_flows[2]["taskType"] == "MULTIPLE_ASYNC"
        assert recorded_flows[2]["parameters"]["orderedDatabaseIds"] == [[101, 102]]
        assert all(flow["parameters"]["generateRollbackPlan"] is True for flow in recorded_flows)
    finally:
        server.shutdown()


def test_odc_resolve_database_rejects_ambiguous_candidates() -> None:
    client = OdcClient(base_url="https://odc.example.com", username="u", password="p")
    ambiguous = [
        {"id": 1, "name": "trade_online", "dataSource": {"name": "亿品主库"}},
        {"id": 2, "name": "trade_online", "dataSource": {"name": "亿品归档生产库"}},
    ]
    with pytest.raises(OdcError, match="多个候选"):
        client.resolve_database(
            ENV_EP,
            schema_name="trade_online",
            keywords=["亿品"],
            cached_databases=ambiguous,
        )


def test_before_create_checks_later_pages_and_fails_closed(monkeypatch):
    client = OdcClient(base_url="https://example.test", username="test", password="test")
    monkeypatch.setattr(client, "ensure_login", lambda: None)

    def get(_method, _path, *, params):
        n = params["page"]
        return {"data": {"page": dict(number=n, totalElements=2, totalPages=2),
                         "contents": [dict(id=n, status="APPROVING", description=f"任务 #{18904 + n}")]}}

    monkeypatch.setattr(client, "_request_json", get)
    assert client.find_related_flow_instances("18906") == []
    assert [r["id"] for r in client.find_related_flow_instances("18906", strict=True)] == [2]
    monkeypatch.setattr(client, "_request_json", lambda *_a, **_k: {"data": {}})
    with pytest.raises(OdcError, match="不完整"):
        client.find_related_flow_instances("18906", strict=True)


def test_ticket_detail_only_returns_matching_order_and_no_sql(monkeypatch):
    client = OdcClient(base_url="https://example.test", username="test", password="test")
    monkeypatch.setattr(client, "ensure_login", lambda: None)
    row = dict(id=2002016, type="MULTIPLE_ASYNC", status="APPROVING", description="#18906 译文", parameters={"sqlContent": "private"})

    def get(method, path):
        assert (method, path) == ("GET", "/api/v2/flow/flowInstances/2002016")
        return {"data": row}

    monkeypatch.setattr(client, "_request_json", get)
    result = client.get_flow_instance(2002016, zentao_id="18906")
    assert set(result) == {"id", "url", "status"} and result["status"] == "APPROVING"
    for change in (dict(description="#189060"), dict(id=999), dict(status=""), dict(type="EXPORT")):
        with monkeypatch.context() as m:
            for key, value in change.items():
                m.setitem(row, key, value)
            with pytest.raises(OdcError, match="不完整"):
                client.get_flow_instance(2002016, zentao_id="18906")
