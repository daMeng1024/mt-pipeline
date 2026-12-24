from io import BytesIO
import socket
from unittest.mock import Mock
from urllib.error import HTTPError, URLError

import pytest

from mt_pipeline.notifier import ShaniuNotifier


@pytest.mark.parametrize(("response", "expected", "detail"), [
    (b'{"errcode":0}', True, "已发送"),
    (b'{"errcode":130101,"errmsg":"private"}', False, "130101"),
    (b'{"errcode":false}', None, "错误码"),
    (b'not json', None, "JSONDecodeError"),
    (TimeoutError("private"), None, "TimeoutError"),
    (URLError(socket.gaierror("private")), False, "gaierror"),
    (HTTPError("private", 403, "private", {}, None), False, "403"),
    (HTTPError("private", 502, "private", {}, None), None, "502"),
])
def test_robot_receipt_never_exposes_raw_response(monkeypatch, response, expected, detail):
    call = Mock(return_value=BytesIO(response)) if isinstance(response, bytes) else Mock(side_effect=response)
    monkeypatch.setattr("mt_pipeline.notifier.urllib.request.urlopen", call)
    sent, reason = ShaniuNotifier.send_robot_markdown("private", "private", "test", "test")
    assert sent is expected and detail in reason and "private" not in reason
    call.assert_called_once()
