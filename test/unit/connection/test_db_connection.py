import logging
import traceback
from contextlib import contextmanager
from typing import (
    Any,
    ContextManager,
)
from unittest.mock import MagicMock

import pyexasol
import pytest

from exasol.ai.mcp.server.connection.db_connection import (
    QUERY_ERROR_PREFIX,
    DbConnection,
    fetchall,
    fetchcol,
    fetchone,
    fetchval,
    generic_db_error_message,
)


def _create_mock_statement(val: Any) -> pyexasol.ExaStatement:
    statement = MagicMock(spec=pyexasol.ExaStatement)
    statement.fetchval.return_value = val
    return statement


def _create_mock_exception(
    ex_type: type[pyexasol.ExaError], connection: pyexasol.ExaConnection
) -> pyexasol.ExaError:
    if issubclass(ex_type, pyexasol.ExaQueryError):
        return ex_type(connection, query="SELECT 1", code=666, message="error")
    if issubclass(ex_type, pyexasol.ExaRequestError):
        return ex_type(connection, code=666, message="error")
    return ex_type(connection, message="error")


class FakeConnectionFactory:
    def __init__(self, results: list[Any], snapshot: bool):
        self.connection = MagicMock(spec=pyexasol.ExaConnection)
        # A real ExaConnection always carries these keys (verbose_error defaults to
        # True in pyexasol); ExaError.__str__() needs them to render, which the
        # sanitizing log call in db_connection.py relies on.
        self.connection.options = {
            "verbose_error": True,
            "dsn": "mock-dsn",
            "user": "mock-user",
        }
        self.connection.is_closed = False
        self.connection.close.side_effect = self._close
        side_effect = [
            (
                _create_mock_exception(res, self.connection)
                if isinstance(res, type) and issubclass(res, pyexasol.ExaError)
                else _create_mock_statement(res)
            )
            for res in results
        ]
        if snapshot:
            self.connection.meta = MagicMock(spec=pyexasol.ExaMetaData)
            self.connection.meta.execute_snapshot.side_effect = side_effect
        else:
            self.connection.execute.side_effect = side_effect
        self.conn_state = []
        # True while the connection is checked out, i.e. before it would be
        # returned to the pool.
        self.checked_out = False
        self.statements = [s for s in side_effect if not isinstance(s, Exception)]

    def _close(self, disconnect: bool = True):
        self.connection.is_closed = True

    @contextmanager
    def __call__(self, no_auth: bool = False) -> ContextManager[pyexasol.ExaConnection]:
        self.connection.is_closed = False
        self.checked_out = True
        try:
            yield self.connection
        finally:
            self.checked_out = False
        self.conn_state.append(self.connection.is_closed)


@pytest.fixture(params=[True, False])
def snapshot(request) -> bool:
    return request.param


def test_fetchall():
    statement = MagicMock(spec=pyexasol.ExaStatement)
    statement.fetchall.return_value = [{"A": 1}, {"A": 2}]
    assert fetchall(statement) == [{"A": 1}, {"A": 2}]


def test_fetchcol():
    statement = MagicMock(spec=pyexasol.ExaStatement)
    statement.fetchcol.return_value = [1, 2, 3]
    assert fetchcol(statement) == [1, 2, 3]


def test_fetchone():
    statement = MagicMock(spec=pyexasol.ExaStatement)
    statement.fetchone.return_value = {"A": 1}
    assert fetchone(statement) == {"A": 1}


def test_fetchval():
    statement = MagicMock(spec=pyexasol.ExaStatement)
    statement.fetchval.return_value = 1
    assert fetchval(statement) == 1


def test_db_connection_execute_success(snapshot):
    """
    Tests the successful execution of a query first time.
    """
    factory = FakeConnectionFactory(results=[1], snapshot=snapshot)
    db_connection = DbConnection(factory)
    result = db_connection.execute_query("SELECT 1", snapshot=snapshot).fetchval()
    assert result == 1
    assert factory.conn_state == [False]


def test_db_connection_execute_failure(snapshot):
    """
    Tests that a non-retryable, non-query pyexasol error (ExaRequestError) is
    sanitized to a generic RuntimeError naming the error type, with the original
    exception preserved as __cause__.
    """
    results = [pyexasol.ExaRequestError, 1]
    factory = FakeConnectionFactory(results=results, snapshot=snapshot)
    db_connection = DbConnection(factory, num_retries=2)
    with pytest.raises(RuntimeError) as exc_info:
        db_connection.execute_query("SELECT 1", snapshot=snapshot)
    assert str(exc_info.value) == generic_db_error_message(pyexasol.ExaRequestError)
    assert isinstance(exc_info.value.__cause__, pyexasol.ExaRequestError)


def test_db_connection_execute_retry_success(snapshot):
    """
    Tests the successful execution of a query after a number of retries, following
    the transient/retryable error (ExaCommunicationError).
    """
    results = [
        pyexasol.ExaCommunicationError,
        pyexasol.ExaCommunicationError,
        1,
    ]
    factory = FakeConnectionFactory(results=results, snapshot=snapshot)
    db_connection = DbConnection(factory, num_retries=3)
    result = db_connection.execute_query("SELECT 1", snapshot=snapshot).fetchval()
    assert result == 1
    assert factory.conn_state == [True, True, False]


def test_db_connection_execute_retry_failure(snapshot):
    """
    Tests that after retries are exhausted, the last ExaCommunicationError is
    sanitized to a generic RuntimeError naming the error type, with the original
    exception preserved as __cause__.
    """
    results = [
        pyexasol.ExaCommunicationError,
        pyexasol.ExaCommunicationError,
        1,
    ]
    factory = FakeConnectionFactory(results=results, snapshot=snapshot)
    db_connection = DbConnection(factory, num_retries=2)
    with pytest.raises(RuntimeError) as exc_info:
        db_connection.execute_query("SELECT 1", snapshot=snapshot)
    assert str(exc_info.value) == generic_db_error_message(
        pyexasol.ExaCommunicationError
    )
    assert isinstance(exc_info.value.__cause__, pyexasol.ExaCommunicationError)


def test_db_connection_execute_runtime_error_not_retried(snapshot):
    """
    Tests that ExaRuntimeError - pyexasol's client-side precondition-failure error
    (e.g. duplicate column names, an already-closed connection) - is never retried,
    since the same query would deterministically fail with the same error on any
    connection. The connection is still closed, but only once, and the second queued
    result (a success) is never reached. `conn_state` stays empty because the
    connection factory's context manager is exited via the propagating exception,
    not normally, so its post-yield bookkeeping never runs - this is exercised
    instead by asserting the connection's `is_closed` directly.
    """
    results = [pyexasol.ExaRuntimeError, 1]
    factory = FakeConnectionFactory(results=results, snapshot=snapshot)
    db_connection = DbConnection(factory, num_retries=3)
    with pytest.raises(RuntimeError) as exc_info:
        db_connection.execute_query("SELECT 1", snapshot=snapshot)
    assert str(exc_info.value) == "error"
    assert isinstance(exc_info.value.__cause__, pyexasol.ExaRuntimeError)
    assert factory.connection.is_closed is True
    assert factory.conn_state == []


def test_db_connection_execute_runtime_error_survives_close_failure(snapshot):
    """
    Tests that if `connection.close()` itself raises (e.g. the disconnect command
    hits a communication error) while handling an ExaRuntimeError, that close
    failure is swallowed rather than replacing the original error: the caller still
    sees the ExaRuntimeError as the cause, not the failure from closing.
    """
    results = [pyexasol.ExaRuntimeError, 1]
    factory = FakeConnectionFactory(results=results, snapshot=snapshot)
    factory.connection.close.side_effect = pyexasol.ExaCommunicationError(
        factory.connection, "disconnect failed"
    )
    db_connection = DbConnection(factory, num_retries=3)
    with pytest.raises(RuntimeError) as exc_info:
        db_connection.execute_query("SELECT 1", snapshot=snapshot)
    assert str(exc_info.value) == "error"
    assert isinstance(exc_info.value.__cause__, pyexasol.ExaRuntimeError)


def test_db_connection_runtime_error_detail_preserved(snapshot):
    """
    Tests that the `.message` of an ExaRuntimeError, e.g. naming the duplicate
    columns, is passed to the caller, without the connection details that are in the
    generic ExaError `__str__` output.
    """
    factory = FakeConnectionFactory(results=[1], snapshot=snapshot)
    text = "Duplicate column names in result set: ID"
    error = pyexasol.ExaRuntimeError(factory.connection, text)
    if snapshot:
        factory.connection.meta.execute_snapshot.side_effect = error
    else:
        factory.connection.execute.side_effect = error
    db_connection = DbConnection(factory)
    with pytest.raises(RuntimeError) as exc_info:
        db_connection.execute_query("SELECT 1", snapshot=snapshot)
    assert str(exc_info.value) == text
    assert exc_info.value.__cause__ is error


@pytest.mark.parametrize(
    "ex_type",
    [
        pyexasol.ExaQueryError,
        pyexasol.ExaQueryTimeoutError,
        pyexasol.ExaQueryAbortError,
    ],
)
def test_db_connection_execute_query_error_detail_preserved(snapshot, ex_type):
    """
    Tests that ExaQueryError (and subclasses) surface the original `.message` to
    the caller: this exception family's `.message` does not carry
    dsn/user/schema/session_id info (unlike the generic ExaError `__str__` output).
    """
    factory = FakeConnectionFactory(results=[ex_type], snapshot=snapshot)
    db_connection = DbConnection(factory, num_retries=2)
    with pytest.raises(RuntimeError) as exc_info:
        db_connection.execute_query("SELECT 1", snapshot=snapshot)
    assert str(exc_info.value) == f"{QUERY_ERROR_PREFIX}error"
    assert isinstance(exc_info.value.__cause__, ex_type)


def test_db_connection_fetch_error_is_sanitized(snapshot):
    """
    Tests that an `ExaError` raised by the `fetch` callable - e.g. a communication
    failure while pulling a later chunk of a large result set, which can only happen
    after query execution has already succeeded - is sanitized the same way as one
    raised during execution. This is the reason `fetch` runs inside `execute_query`'s
    try/except instead of callers fetching from the returned statement afterwards.
    """
    factory = FakeConnectionFactory(results=[1], snapshot=snapshot)
    db_connection = DbConnection(factory, num_retries=2)

    def fetch(statement):
        raise pyexasol.ExaCommunicationError(factory.connection, "connection dropped")

    with pytest.raises(RuntimeError) as exc_info:
        db_connection.execute_query("SELECT 1", snapshot=snapshot, fetch=fetch)
    assert str(exc_info.value) == generic_db_error_message(
        pyexasol.ExaCommunicationError
    )
    assert isinstance(exc_info.value.__cause__, pyexasol.ExaCommunicationError)


def test_db_connection_fetch_while_checked_out(snapshot):
    """
    Tests that the result is fetched while the connection is still checked out.
    Fetching after the connection is back in the pool lets a concurrent request use
    the same connection, which fails with `ExaConcurrencyError`.
    """
    factory = FakeConnectionFactory(results=[1], snapshot=snapshot)
    db_connection = DbConnection(factory, num_retries=2)
    checked_out_at_fetch = []

    def fetch(statement):
        checked_out_at_fetch.append(factory.checked_out)
        return statement.fetchval()

    result = db_connection.execute_query("SELECT 1", snapshot=snapshot, fetch=fetch)
    assert result == 1
    assert checked_out_at_fetch == [True]


def _record_close(factory: FakeConnectionFactory, statement: MagicMock) -> list[bool]:
    """
    Makes the mock statement record, on each close() call, whether the connection
    was still checked out.
    """
    checked_out_at_close = []
    statement.close.side_effect = lambda: checked_out_at_close.append(
        factory.checked_out
    )
    return checked_out_at_close


def test_db_connection_statement_closed_after_fetch(snapshot):
    """
    Tests that the statement is closed after `fetch`, while the connection is still
    checked out, so that no `closeResultSet` is sent later over a pooled connection.
    """
    factory = FakeConnectionFactory(results=[1], snapshot=snapshot)
    db_connection = DbConnection(factory, num_retries=2)
    statement = factory.statements[0]
    checked_out_at_close = _record_close(factory, statement)

    db_connection.execute_query("SELECT 1", snapshot=snapshot, fetch=fetchval)
    assert checked_out_at_close == [True]


def test_db_connection_statement_close_error_ignored(snapshot):
    """
    Tests that a failure to close the statement after a successful fetch is
    ignored: the fetched result is returned and the query is not retried.
    """
    factory = FakeConnectionFactory(results=[1, 2], snapshot=snapshot)
    db_connection = DbConnection(factory, num_retries=2)
    factory.statements[0].close.side_effect = pyexasol.ExaCommunicationError(
        factory.connection, "connection dropped"
    )

    result = db_connection.execute_query("SELECT 1", snapshot=snapshot, fetch=fetchval)
    assert result == 1
    assert factory.conn_state == [False]


def test_db_connection_statement_closed_on_fetch_error(snapshot):
    """
    Tests that the statement is closed, while the connection is still checked out,
    when `fetch` raises.
    """
    factory = FakeConnectionFactory(results=[1], snapshot=snapshot)
    db_connection = DbConnection(factory, num_retries=2)
    checked_out_at_close = _record_close(factory, factory.statements[0])

    def fetch(statement):
        raise pyexasol.ExaRuntimeError(factory.connection, "fetch failed")

    with pytest.raises(RuntimeError):
        db_connection.execute_query("SELECT 1", snapshot=snapshot, fetch=fetch)
    assert checked_out_at_close == [True]


def test_db_connection_previous_statement_closed_on_query_error(snapshot):
    """
    Tests that, in a list of queries, the statement of an earlier query is closed,
    while the connection is still checked out, when a later query fails. The
    failed query's error keeps the earlier statement referenced after the connection
    has been returned to the pool.
    """
    factory = FakeConnectionFactory(
        results=[1, pyexasol.ExaQueryError], snapshot=snapshot
    )
    db_connection = DbConnection(factory, num_retries=2)
    checked_out_at_close = _record_close(factory, factory.statements[0])

    with pytest.raises(RuntimeError):
        db_connection.execute_query(
            ["SELECT 1", "SELECT 2"], snapshot=snapshot, fetch=fetchval
        )
    assert checked_out_at_close == [True]


def test_db_connection_fetch_communication_error_not_retried(snapshot):
    """
    Tests that a communication error while fetching is not retried, unlike one
    raised during execution. The query has already run, and a retry would run it
    again. The connection is discarded.
    """
    factory = FakeConnectionFactory(results=[1, 2], snapshot=snapshot)
    db_connection = DbConnection(factory, num_retries=2)
    execute = (
        factory.connection.meta.execute_snapshot
        if snapshot
        else factory.connection.execute
    )

    def fetch(statement):
        raise pyexasol.ExaCommunicationError(factory.connection, "connection dropped")

    with pytest.raises(RuntimeError):
        db_connection.execute_query("SELECT 1", snapshot=snapshot, fetch=fetch)
    assert execute.call_count == 1
    assert factory.connection.is_closed


def test_db_connection_fetch_non_pyexasol_error_propagates_unmodified(snapshot):
    """
    Tests that a bug in our own code raised from the `fetch` callable is not caught
    or sanitized by execute_query, and propagates unmodified - mirroring the same
    guarantee for errors raised during execution.
    """
    factory = FakeConnectionFactory(results=[1], snapshot=snapshot)
    db_connection = DbConnection(factory, num_retries=2)

    def fetch(statement):
        raise TypeError("boom")

    with pytest.raises(TypeError, match="boom"):
        db_connection.execute_query("SELECT 1", snapshot=snapshot, fetch=fetch)


def test_db_connection_execute_non_pyexasol_error_propagates_unmodified(snapshot):
    """
    Tests that a bug in our own code (a non-pyexasol exception) is not caught or
    sanitized by execute_query, and propagates unmodified.
    """
    factory = FakeConnectionFactory(results=[1], snapshot=snapshot)
    if snapshot:
        factory.connection.meta.execute_snapshot.side_effect = TypeError("boom")
    else:
        factory.connection.execute.side_effect = TypeError("boom")
    db_connection = DbConnection(factory, num_retries=2)
    with pytest.raises(TypeError, match="boom"):
        db_connection.execute_query("SELECT 1", snapshot=snapshot)


def test_db_connection_execute_error_is_logged_with_full_detail(snapshot, caplog):
    """
    Tests that the original exception's full, unsanitized detail (e.g. dsn, user -
    see FakeConnectionFactory) is logged server-side at WARNING level via `exc_info`,
    while the exception raised to the caller only carries the sanitized message.
    """
    factory = FakeConnectionFactory(results=[pyexasol.ExaQueryError], snapshot=snapshot)
    db_connection = DbConnection(factory, num_retries=2)
    with caplog.at_level(logging.WARNING):
        with pytest.raises(RuntimeError) as exc_info:
            db_connection.execute_query("SELECT 1", snapshot=snapshot)
    assert len(caplog.records) == 1
    record = caplog.records[0]
    assert record.levelno == logging.WARNING
    assert record.exc_info is not None
    logged_detail = "".join(traceback.format_exception(*record.exc_info))
    assert factory.connection.options["dsn"] in logged_detail
    assert factory.connection.options["user"] in logged_detail
    assert factory.connection.options["dsn"] not in str(exc_info.value)
    assert factory.connection.options["user"] not in str(exc_info.value)


@pytest.mark.parametrize(
    "ex_type",
    [
        pyexasol.ExaQueryError,
        pyexasol.ExaRequestError,
        pyexasol.ExaRuntimeError,
        pyexasol.ExaConnectionFailedError,
    ],
)
def test_db_connection_verbose_errors(snapshot, ex_type):
    """
    Tests that with `verbose_errors` enabled, the caller receives the error type and
    the full pyexasol error text (including the dsn and user) for both query and
    non-query errors, with the original exception preserved as __cause__. Query
    errors keep the query error prefix.
    """
    factory = FakeConnectionFactory(results=[ex_type], snapshot=snapshot)
    factory.connection.current_schema.return_value = "mock-schema"
    factory.connection.session_id.return_value = "mock-session"
    db_connection = DbConnection(factory, num_retries=1, verbose_errors=True)
    with pytest.raises(RuntimeError) as exc_info:
        db_connection.execute_query("SELECT 1", snapshot=snapshot)
    message = str(exc_info.value)
    cause = exc_info.value.__cause__
    assert isinstance(cause, ex_type)
    prefix = QUERY_ERROR_PREFIX if issubclass(ex_type, pyexasol.ExaQueryError) else ""
    assert message == f"{prefix}{ex_type.__name__}: {str(cause).strip()}"
    assert factory.connection.options["dsn"] in message
    assert factory.connection.options["user"] in message


@pytest.mark.parametrize(
    "ex_type",
    [pyexasol.ExaConnectionFailedError, pyexasol.ExaConnectionDsnError],
)
def test_db_connection_generic_message_hides_detail(snapshot, ex_type):
    """
    Tests that with `verbose_errors` disabled (the default), the generic message
    names the error type but carries neither the original `.message` - which for a
    real connection error can contain the database hostname - nor the dsn/user.
    """
    secret_host = "secret-db-host.internal"
    factory = FakeConnectionFactory(results=[1], snapshot=snapshot)
    error = ex_type(factory.connection, f"Could not resolve hostname [{secret_host}]")
    if snapshot:
        factory.connection.meta.execute_snapshot.side_effect = error
    else:
        factory.connection.execute.side_effect = error
    db_connection = DbConnection(factory, num_retries=1)
    with pytest.raises(RuntimeError) as exc_info:
        db_connection.execute_query("SELECT 1", snapshot=snapshot)
    message = str(exc_info.value)
    assert message == generic_db_error_message(ex_type)
    assert secret_host not in message
    assert factory.connection.options["dsn"] not in message
    assert factory.connection.options["user"] not in message


@pytest.mark.parametrize(
    ("ex_type", "log_message"),
    [
        (pyexasol.ExaQueryError, "Query execution failed with a database error"),
        (
            pyexasol.ExaRequestError,
            "A pyexasol error occurred while executing a query",
        ),
    ],
)
def test_db_connection_log_message_by_error_kind(
    snapshot, caplog, ex_type, log_message
):
    """
    Tests that query errors and other pyexasol errors are logged with different
    messages, so that the server log can tell SQL mistakes from connection problems.
    """
    factory = FakeConnectionFactory(results=[ex_type], snapshot=snapshot)
    db_connection = DbConnection(factory, num_retries=1)
    with caplog.at_level(logging.WARNING):
        with pytest.raises(RuntimeError):
            db_connection.execute_query("SELECT 1", snapshot=snapshot)
    assert [r.getMessage() for r in caplog.records] == [log_message]


_CLEANUP = "ALTER SESSION SET X = 'OFF'"


def _record_cleanup(
    factory: FakeConnectionFactory, cleanup_error: Exception | None = None
) -> list[bool]:
    """
    Routes the cleanup query, which is always executed with `execute`, to a separate
    mock, leaving the queries to the results set up by the factory. Returns a list
    recording, for each cleanup query executed, whether the connection was still
    checked out.
    """
    query_results = factory.connection.execute.side_effect
    checked_out_at_cleanup = []

    def execute(query: str):
        if query != _CLEANUP:
            result = next(query_results)
            if isinstance(result, Exception):
                raise result
            return result
        checked_out_at_cleanup.append(factory.checked_out)
        if cleanup_error is not None:
            raise cleanup_error
        return _create_mock_statement(None)

    factory.connection.execute.side_effect = execute
    return checked_out_at_cleanup


def test_db_connection_cleanup_after_success(snapshot):
    """
    Tests that the cleanup query runs after successful queries, after the result is
    fetched, while the connection is still checked out, and the connection is kept.
    """
    factory = FakeConnectionFactory(results=[1, 2], snapshot=snapshot)
    checked_out_at_cleanup = _record_cleanup(factory)
    fetched = []

    def fetch(statement):
        fetched.append(checked_out_at_cleanup.copy())
        return statement.fetchval()

    db_connection = DbConnection(factory, num_retries=2)
    result = db_connection.execute_query(
        ["SELECT 1", "SELECT 2"],
        snapshot=snapshot,
        fetch=fetch,
        cleanup_queries=[_CLEANUP],
    )
    assert result == 2
    assert fetched == [[]]
    assert checked_out_at_cleanup == [True]
    assert factory.conn_state == [False]


def test_db_connection_cleanup_after_query_error(snapshot):
    """
    Tests that the cleanup query runs after a query error, which keeps the
    connection, while the connection is still checked out, and the query error is
    raised.
    """
    factory = FakeConnectionFactory(
        results=[1, pyexasol.ExaQueryError, 2], snapshot=snapshot
    )
    checked_out_at_cleanup = _record_cleanup(factory)
    db_connection = DbConnection(factory, num_retries=2)

    with pytest.raises(RuntimeError, match=f"{QUERY_ERROR_PREFIX}error"):
        db_connection.execute_query(
            ["SELECT 1", "SELECT 2", "SELECT 3"],
            snapshot=snapshot,
            cleanup_queries=[_CLEANUP],
        )
    assert checked_out_at_cleanup == [True]
    assert not factory.connection.is_closed


_CLEANUP_ERRORS = [
    pyexasol.ExaQueryError(
        MagicMock(), query=_CLEANUP, code=777, message="cleanup failed"
    ),
    pyexasol.ExaCommunicationError(MagicMock(), "cleanup failed"),
    OSError("cleanup failed"),
]


@pytest.mark.parametrize("cleanup_error", _CLEANUP_ERRORS)
def test_db_connection_cleanup_error_after_query_error(cleanup_error):
    """
    Tests that a failing cleanup query, after a query error, discards the
    connection, and doesn't mask the query error.
    """
    factory = FakeConnectionFactory(results=[1, pyexasol.ExaQueryError], snapshot=False)
    _record_cleanup(factory, cleanup_error)
    db_connection = DbConnection(factory, num_retries=2)

    with pytest.raises(RuntimeError, match=f"{QUERY_ERROR_PREFIX}error") as ex_info:
        db_connection.execute_query(
            ["SELECT 1", "SELECT 2"], snapshot=False, cleanup_queries=[_CLEANUP]
        )
    assert "cleanup failed" not in str(ex_info.value)
    factory.connection.close.assert_called_once_with(disconnect=False)
    assert factory.connection.is_closed


@pytest.mark.parametrize("cleanup_error", _CLEANUP_ERRORS)
def test_db_connection_cleanup_error_after_success(snapshot, cleanup_error, caplog):
    """
    Tests that a failing cleanup query, after successful queries, discards the
    connection, is logged, and doesn't mask the result. It's not retried.
    """
    factory = FakeConnectionFactory(results=[1], snapshot=snapshot)
    checked_out_at_cleanup = _record_cleanup(factory, cleanup_error)
    db_connection = DbConnection(factory, num_retries=2)

    with caplog.at_level(logging.WARNING):
        result = db_connection.execute_query(
            "SELECT 1", snapshot=snapshot, fetch=fetchval, cleanup_queries=[_CLEANUP]
        )
    assert result == 1
    assert "cleanup query failed" in caplog.text
    assert checked_out_at_cleanup == [True]
    factory.connection.close.assert_called_once_with(disconnect=False)
    assert factory.connection.is_closed


@pytest.mark.parametrize(
    "ex_type", [pyexasol.ExaCommunicationError, pyexasol.ExaRuntimeError]
)
def test_db_connection_cleanup_skipped_on_discarded_connection(ex_type):
    """
    Tests that the cleanup query is skipped after an error that discards the
    connection.
    """
    factory = FakeConnectionFactory(results=[ex_type], snapshot=False)
    checked_out_at_cleanup = _record_cleanup(factory)
    db_connection = DbConnection(factory, num_retries=1)

    with pytest.raises(RuntimeError):
        db_connection.execute_query(
            "SELECT 1", snapshot=False, cleanup_queries=[_CLEANUP]
        )
    assert checked_out_at_cleanup == []


@pytest.mark.parametrize(
    ("fetch_error", "expected_error", "expected_cleanup"),
    [
        (TypeError("fetch failed"), TypeError, [True]),
        (
            pyexasol.ExaCommunicationError(MagicMock(), "fetch failed"),
            RuntimeError,
            [],
        ),
    ],
)
def test_db_connection_cleanup_after_fetch_error(
    fetch_error, expected_error, expected_cleanup
):
    """
    Tests that the cleanup query runs after a fetch error, unless the connection
    has been closed, and the fetch error is raised.
    """
    factory = FakeConnectionFactory(results=[1], snapshot=False)
    checked_out_at_cleanup = _record_cleanup(factory)
    db_connection = DbConnection(factory, num_retries=2)

    def fetch(statement):
        raise fetch_error

    with pytest.raises(expected_error):
        db_connection.execute_query(
            "SELECT 1", snapshot=False, fetch=fetch, cleanup_queries=[_CLEANUP]
        )
    assert checked_out_at_cleanup == expected_cleanup


def test_db_connection_multiple_cleanup_queries():
    """
    Tests that all cleanup queries are executed, in order, after the queries, and
    their statements closed.
    """
    factory = FakeConnectionFactory(results=[1, 2, 3], snapshot=False)
    db_connection = DbConnection(factory, num_retries=2)

    result = db_connection.execute_query(
        "SELECT 1",
        snapshot=False,
        fetch=fetchval,
        cleanup_queries=["CLEANUP 1", "CLEANUP 2"],
    )
    assert result == 1
    assert [c.kwargs["query"] for c in factory.connection.execute.call_args_list] == [
        "SELECT 1",
        "CLEANUP 1",
        "CLEANUP 2",
    ]
    for statement in factory.statements:
        statement.close.assert_called()


def test_db_connection_cleanup_once_after_retry():
    """
    Tests that, after a retried communication error, the cleanup query runs once, on
    the connection that executed the queries.
    """
    factory = FakeConnectionFactory(
        results=[pyexasol.ExaCommunicationError, 1], snapshot=False
    )
    checked_out_at_cleanup = _record_cleanup(factory)
    db_connection = DbConnection(factory, num_retries=2)

    result = db_connection.execute_query(
        "SELECT 1", snapshot=False, fetch=fetchval, cleanup_queries=[_CLEANUP]
    )
    assert result == 1
    assert checked_out_at_cleanup == [True]


def test_db_connection_no_cleanup_by_default(snapshot):
    factory = FakeConnectionFactory(results=[1], snapshot=snapshot)
    checked_out_at_cleanup = _record_cleanup(factory)
    db_connection = DbConnection(factory, num_retries=2)

    db_connection.execute_query("SELECT 1", snapshot=snapshot, fetch=fetchval)
    assert checked_out_at_cleanup == []


def test_db_connection_discarded_without_disconnect_request():
    """
    Tests that a connection discarded after an error is closed without the
    `disconnect` request, which is likely to fail on a broken connection.
    """
    factory = FakeConnectionFactory(
        results=[pyexasol.ExaCommunicationError, 1], snapshot=False
    )
    db_connection = DbConnection(factory, num_retries=2)

    result = db_connection.execute_query("SELECT 1", snapshot=False, fetch=fetchval)
    assert result == 1
    factory.connection.close.assert_called_once_with(disconnect=False)
    assert factory.conn_state == [True, False]


def test_db_connection_retry_survives_close_failure():
    """
    Tests that a failure to close the connection after a communication error
    doesn't mask the error and stop the retry.
    """
    factory = FakeConnectionFactory(
        results=[pyexasol.ExaCommunicationError, 1], snapshot=False
    )
    factory.connection.close.side_effect = OSError("close failed")
    db_connection = DbConnection(factory, num_retries=2)

    result = db_connection.execute_query("SELECT 1", snapshot=False, fetch=fetchval)
    assert result == 1
