"""Exercise error response ownership in the integration control client."""

from __future__ import annotations

from email.message import Message
from io import BytesIO
from unittest.mock import patch
from urllib import error, request, response

import pytest
from _control_http import open_control, read_control_error


_URL = "http://127.0.0.1/load?actor_id=42"


def test_error_details_are_bounded_and_tolerate_invalid_utf8() -> None:
    """Only the first 4096 bytes of a failed response enter the diagnostic."""
    body = BytesIO(b"\xff" + b"x" * 4095 + b"trailing data")
    failure = error.HTTPError(_URL, 404, "Not Found", Message(), body)
    with (
        patch.object(request, "urlopen", side_effect=failure),
        patch.object(body, "read", wraps=body.read) as read,
        pytest.raises(error.HTTPError) as caught,
    ):
        open_control(_URL, timeout=1.0)

    assert caught.value is failure
    assert body.closed
    read.assert_called_once_with(4096)
    assert failure.__notes__ == [f"{_URL}: \ufffd" + "x" * 4095]


@pytest.mark.parametrize("operation", ["read", "close"])
def test_diagnostic_io_failure_preserves_http_error(operation: str) -> None:
    """A failed read or close leaves the server's status and traceback intact."""
    with BytesIO(b"no saved state") as body:
        failure = error.HTTPError(_URL, 404, "Not Found", Message(), body)
        with (
            patch.object(request, "urlopen", side_effect=failure),
            patch.object(body, operation, side_effect=TimeoutError(f"{operation} timed out")),
            pytest.raises(error.HTTPError) as caught,
        ):
            open_control(_URL, timeout=1.0)

        assert caught.value is failure
        assert any(f"{operation} timed out" in note for note in failure.__notes__)
        if operation == "read":
            assert body.closed


def test_expected_error_returns_complete_body_after_close() -> None:
    """An expected response supplies the whole payload even beyond the diagnostic limit."""
    payload = b"x" * 4097
    failure = error.HTTPError(_URL, 503, "Unavailable", Message(), BytesIO(payload))
    with patch.object(request, "urlopen", side_effect=failure):
        body = read_control_error(_URL, status=503, timeout=1.0)
    assert failure.closed
    assert body == payload


def test_wrong_error_status_preserves_server_diagnostic() -> None:
    """A different failure still carries its original status and body."""
    failure = error.HTTPError(_URL, 404, "Not Found", Message(), BytesIO(b"no saved state"))
    with (
        patch.object(request, "urlopen", side_effect=failure),
        pytest.raises(error.HTTPError) as caught,
    ):
        read_control_error(_URL, status=503, timeout=1.0)
    assert caught.value is failure
    assert failure.closed
    assert "no saved state" in failure.__notes__[0]


def test_unexpected_success_closes_response() -> None:
    """A successful response to a negative test fails with both statuses."""
    success = response.addinfourl(BytesIO(), Message(), _URL, 200)
    with (
        patch.object(request, "urlopen", return_value=success),
        pytest.raises(AssertionError, match="expected HTTP 404, got 200"),
    ):
        read_control_error(_URL, status=404, timeout=1.0)
    assert success.closed
