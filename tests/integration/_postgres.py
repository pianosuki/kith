"""Private schemas for the live Postgres integration tests."""

from __future__ import annotations

import ctypes
import os
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from uuid import uuid4

import pytest


_PG_HOST_ENV = "KITH_PG_HOST"
_PG_PORT_ENV = "KITH_PG_PORT"
_PG_DB_ENV = "KITH_PG_DB"
_PG_USER_ENV = "KITH_PG_USER"
_PG_PASSWORD_ENV = "KITH_PG_PASSWORD"

_DEFAULT_HOST = "localhost"
_DEFAULT_PORT = 5432
_DEFAULT_DB = "kith_example"
_DEFAULT_USER = "kith"

# libpq is already a link-time dependency of libkith_db.so; loading it a
# second time by soname returns a handle to the same mapping.
_PG_SONAMES = (
    ("libpq.dylib", "libpq.5.dylib") if sys.platform == "darwin" else ("libpq.so.5", "libpq.so")
)


def is_postgres_test(item: pytest.Item) -> bool:
    """Return whether the collected test belongs to the Postgres worker group."""
    return any(
        mark.args == ("postgres",) or mark.kwargs.get("name") == "postgres"
        for mark in item.iter_markers("xdist_group")
    )


def _load_libpq() -> ctypes.CDLL | None:
    """Load libpq and bind the procedures the probe and provisioning use."""
    lib = None
    for soname in _PG_SONAMES:
        try:
            lib = ctypes.CDLL(soname)
            break
        except OSError:
            continue
    if lib is None:
        return None
    lib.PQconnectdbParams.argtypes = [
        ctypes.POINTER(ctypes.c_char_p),
        ctypes.POINTER(ctypes.c_char_p),
        ctypes.c_int,
    ]
    lib.PQconnectdbParams.restype = ctypes.c_void_p
    lib.PQstatus.argtypes = [ctypes.c_void_p]
    lib.PQstatus.restype = ctypes.c_int
    lib.PQerrorMessage.argtypes = [ctypes.c_void_p]
    lib.PQerrorMessage.restype = ctypes.c_char_p
    lib.PQexec.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
    lib.PQexec.restype = ctypes.c_void_p
    lib.PQresultStatus.argtypes = [ctypes.c_void_p]
    lib.PQresultStatus.restype = ctypes.c_int
    lib.PQresultErrorMessage.argtypes = [ctypes.c_void_p]
    lib.PQresultErrorMessage.restype = ctypes.c_char_p
    lib.PQntuples.argtypes = [ctypes.c_void_p]
    lib.PQntuples.restype = ctypes.c_int
    lib.PQclear.argtypes = [ctypes.c_void_p]
    lib.PQclear.restype = None
    lib.PQfinish.argtypes = [ctypes.c_void_p]
    lib.PQfinish.restype = None
    return lib


def _connect(lib: ctypes.CDLL) -> int | None:
    """Open one connection to the configured server, or return ``None``."""
    keywords = ["host", "port", "dbname", "user", "connect_timeout"]
    values: list[str] = [
        os.environ.get(_PG_HOST_ENV, _DEFAULT_HOST),
        os.environ.get(_PG_PORT_ENV, str(_DEFAULT_PORT)),
        os.environ.get(_PG_DB_ENV, _DEFAULT_DB),
        os.environ.get(_PG_USER_ENV, _DEFAULT_USER),
        "2",
    ]
    password = os.environ.get(_PG_PASSWORD_ENV, "")
    if password:
        keywords.insert(4, "password")
        values.insert(4, password)

    kw_arr = (ctypes.c_char_p * (len(keywords) + 1))(
        *[kw.encode("utf-8") for kw in keywords],
        None,
    )
    val_arr = (ctypes.c_char_p * (len(values) + 1))(
        *[val.encode("utf-8") for val in values],
        None,
    )
    conn: int | None = lib.PQconnectdbParams(kw_arr, val_arr, 0)
    return conn


@contextmanager
def _connection(lib: ctypes.CDLL) -> Iterator[int]:
    conn = _connect(lib)
    if conn is None:
        raise RuntimeError("libpq returned no connection")
    try:
        if lib.PQstatus(conn) != 0:
            reason = lib.PQerrorMessage(conn).decode(errors="replace").strip()
            if os.environ.get("CI"):
                pytest.fail(reason)
            pytest.skip(reason)
        yield conn
    finally:
        lib.PQfinish(conn)


def _execute(lib: ctypes.CDLL, conn: int, sql: str) -> int:
    """Return the row count for a query or zero for DDL."""
    result = lib.PQexec(conn, sql.encode())
    if result is None:
        raise RuntimeError("Postgres returned no result for schema management")
    try:
        if lib.PQresultStatus(result) not in (1, 2):  # PGRES_COMMAND_OK, PGRES_TUPLES_OK
            raise RuntimeError(lib.PQresultErrorMessage(result).decode(errors="replace"))
        return int(lib.PQntuples(result))
    finally:
        lib.PQclear(result)


@contextmanager
def isolated_schema(*, game_state: bool = False) -> Iterator[str]:
    """Restrict libpq connections to one test schema until its pools close.

    Args:
        game_state: Provision the table expected by the persistence example.

    Yields:
        The generated schema identifier.

    Raises:
        RuntimeError: Postgres rejects schema management or overrides the search path.
    """
    if not os.environ.get("CI") and os.environ.get("KITH_SKIP_POSTGRES") == "1":
        pytest.skip("Postgres disabled locally")
    lib = _load_libpq()
    if lib is None:
        if os.environ.get("CI"):
            pytest.fail("libpq not found")
        pytest.skip("libpq not found")

    name = f"kith_test_{uuid4().hex}"
    with pytest.MonkeyPatch.context() as patch:
        # The probe and all pool slots, including reconnects, inherit the same startup options.
        options = os.environ.get("PGOPTIONS", "")
        patch.setenv("PGOPTIONS", f"{options} -c search_path={name}".strip())
        with _connection(lib) as conn:
            _execute(lib, conn, f"CREATE SCHEMA {name}")
            try:
                # A service file can override PGOPTIONS. Reject public fallback even when
                # the private schema comes first in the effective search path.
                if not _execute(
                    lib,
                    conn,
                    f"SELECT 1 WHERE pg_catalog.current_schema() = '{name}' "
                    f"AND pg_catalog.current_setting('search_path') = '{name}'",
                ):
                    raise RuntimeError(f"Postgres search_path must contain only {name}")
                if game_state:
                    _execute(
                        lib,
                        conn,
                        f"CREATE TABLE {name}.game_state (key text PRIMARY KEY, value text NOT NULL)",
                    )
                yield name
            finally:
                # One implicit transaction keeps cleanup atomic. External dependents
                # block teardown instead of being dropped with the test tables.
                _execute(
                    lib,
                    conn,
                    "SET LOCAL lock_timeout = '5s'; SET LOCAL client_min_messages = warning; "
                    f"DROP TABLE IF EXISTS {name}.game_state, {name}.db_api_txn_test RESTRICT; "
                    f"DROP SCHEMA {name} RESTRICT",
                )
