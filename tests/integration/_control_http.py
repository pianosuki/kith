"""Control requests with deterministic error response cleanup."""

from __future__ import annotations

from http.client import HTTPException, HTTPResponse
from typing import cast
from urllib import error, request


_ERROR_BODY_LIMIT = 4096


def open_control(target: str | request.Request, *, timeout: float) -> HTTPResponse:
    """Open a control response and attach bounded error details to a failed request.

    Args:
        target: Control URL or prepared request.
        timeout: Socket timeout in seconds.

    Returns:
        The successful HTTP response.

    Raises:
        error.HTTPError: The original status and reason, with the response closed
            and diagnostic details attached as exception notes.

    Ownership:
        The caller closes the successful response.
    """
    try:
        return cast(HTTPResponse, request.urlopen(target, timeout=timeout))
    except error.HTTPError as exc:
        _close_error(exc)
        raise


def read_control_error(target: str | request.Request, *, status: int, timeout: float) -> bytes:
    """Read an expected error body and close the response before returning.

    Args:
        target: Control URL or prepared request.
        status: Expected HTTP error status.
        timeout: Socket timeout in seconds.

    Returns:
        The complete body for assertions on the server's error contract.

    Raises:
        AssertionError: The request succeeded.
        error.HTTPError: The server returned a different error status.
    """
    try:
        with request.urlopen(target, timeout=timeout) as response:
            raise AssertionError(f"expected HTTP {status}, got {response.status}")
    except error.HTTPError as exc:
        if exc.code != status:
            _close_error(exc)
            raise
        with exc:
            return exc.read()


def _close_error(exc: error.HTTPError) -> None:
    try:
        with exc:
            body = exc.read(_ERROR_BODY_LIMIT).decode(errors="replace")
            exc.add_note(f"{exc.url}: {body}")
    except (OSError, HTTPException, ValueError) as failure:
        exc.add_note(f"{exc.url}: error response I/O failed ({failure!r})")
