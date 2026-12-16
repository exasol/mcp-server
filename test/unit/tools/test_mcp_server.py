from textwrap import dedent
from unittest.mock import (
    MagicMock,
    patch,
)

import pytest
import sqlglot.expressions as exp

from exasol.ai.mcp.server.setup.server_settings import McpServerSettings
from exasol.ai.mcp.server.tools.mcp_server import (
    _PROFILE_OFF,
    _PROFILE_ON,
    MULTIPLE_STATEMENTS_MESSAGE,
    NOT_SELECT_QUERY_MESSAGE,
    UNPARSABLE_QUERY_MESSAGE,
    ExasolMCPServer,
    _build_column_summaries,
    _build_current_preprocessor_query,
    _build_list_preprocessors_query,
    _build_preview_query,
    _build_profile_select,
    _build_set_preprocessor_query,
    _build_stats_query,
    _build_top_values_query,
    _is_numeric_type,
    _statement_to_tabular,
    create_query_elicitation_type,
    remove_info_column,
    validate_select_query,
)
from exasol.ai.mcp.server.tools.meta_query import INFO_COLUMN
from exasol.ai.mcp.server.tools.schema.db_output_schema import (
    DBColumn,
    DBEmitFunction,
    DBObject,
    DBReturnFunction,
    DBTable,
    QueryResult,
)
from test.utils.text_utils import collapse_spaces


def _mock_connection() -> MagicMock:
    """
    A `MagicMock` standing in for `DbConnection`, wired so that `execute_query`
    applies its `fetch` argument to the mock statement (`execute_query.return_value`)
    the same way the real `DbConnection.execute_query` does.
    """
    connection = MagicMock()
    mock_statement = connection.execute_query.return_value

    def execute_query(*args, fetch=lambda statement: statement, **kwargs):
        return fetch(mock_statement)

    connection.execute_query.side_effect = execute_query
    return connection


def sample_select_query() -> str:

    return dedent("""
        WITH T2 AS (
            SELECT "DOC_ID"
            FROM "NLP"."TOPIC" T3
            WHERE T3."SETUP"='{TOPICS=["Select", "Insert", "Update", "Delete"]}'
        )
        WITH T1 AS (
            SELECT
                ROWID AS "ROWID",
                "DOC_ID",
                "TEXT"
            FROM NLP."DOCUMENTS"
        )
        SELECT "NLP"."TOPIC_CLASSIFIER_UDF"(
            T1."DOC_ID",
            T1."TEXT"
        )
        FROM T1
        LEFT OUTER JOIN T2 ON
            T1."DOC_ID"=T2."DOC_ID"
        WHERE
            T2."DOC_ID" IS NULL
        GROUP BY IPROC(), MOD(T1."ROWID", 2)
    """)


def sample_insert_query() -> str:

    return dedent(f"""
        INSERT INTO "NLP"."TOPIC"(
            "DOC_ID",
            "TOPIC_NAME",
            "ERROR_MESSAGE",
            "SETUP"
        )
        {sample_select_query()}
    """)


def sample_merge_query() -> str:
    return dedent(f"""
        MERGE INTO "NLP"."TEMP_TOPIC" T
        USING
        {sample_select_query()}
        AS U ON T."DOC_ID" = U."DOC_ID"
        WHEN MATCHED THEN
            UPDATE SET
                T."TOPIC_NAME" = U."TOPIC_NAME",
                T."SETUP" = U."SETUP"
            WHERE U."ERROR_MESSAGE" IS NULL
        WHEN NOT MATCHED THEN
            INSERT VALUES (
                U."DOC_ID",
                U."TOPIC_NAME",
                U."ERROR_MESSAGE",
                U."SETUP"
            )
    """)


def sample_create_table_query() -> str:

    return dedent(f"""
        CREATE OR REPLACE TABLE "NLP"."TEMP_TOPIC" AS
        {sample_select_query()}
    """)


def sample_export_query() -> str:
    return dedent(f"""
        EXPORT (
            {sample_select_query()}
        )
        INTO CSV
        AT 'https://testbucket.s3.amazonaws.com'
        USER 'my-ID' IDENTIFIED BY 'my-secret-key;sse_type=AES256'
        FILE 'testpath/my_topics.csv';
    """)


def sample_select_into_query() -> str:

    return dedent("""
        SELECT
            T1."DOC_ID",
            T2."TOPIC_NAME",
            T1."ERROR_MESSAGE",
            T3."SETUP"
        INTO TABLE "NLP"."TOPIC_DENORM"
        FROM "NLP"."TOPIC" T1
        LEFT OUTER JOIN "NLP"."TOPIC_LOOKUP" T2
        ON T1."TOPIC_NAME" = T2."ID"
        LEFT OUTER JOIN "NLP"."SETUP_LOOKUP" T3
        ON T1."SETUP" = T3."ID"
    """)


def sample_select_udf_emits_query() -> str:
    return dedent("""
        SELECT "MyUDF"("input1", "input2", 1000, 'xyz')
        EMITS (dbl_value DOUBLE, "text_value" VARCHAR(200))
        FROM "MyTable"
        WHERE "SomeKey"='Y'
    """)


def sample_invalid_query() -> str:
    return "FOR cnt := 1 TO max_cnt SELECT cnt"


_S1 = 'SELECT "A" FROM "S"."T1"'
_S2 = 'SELECT "B" FROM "S"."T2"'
_S_INTO = 'SELECT "B" INTO TABLE "S"."T3" FROM "S"."T2"'

# The queries below have a text that looks like an EMITS clause, but lies in a comment
# or a string literal for the database. The quoted "column name" in it contains comment
# markers or quotes. Removing this text as a whole would change where a comment or
# a string ends, and so make the statement that the database executes look like
# a plain SELECT. The names in the hidden statements are not quoted, because a double
# quote would end the quoted "column name".
_EMITS_HIDES_CREATE_IN_BLOCK_COMMENT = (
    '/*EMITS ("*/ CREATE TABLE T3 (A INT) --" INT) */ SELECT 1 FROM DUAL'
)
_EMITS_HIDES_CREATE_IN_LINE_COMMENT = (
    '--EMITS ("\nCREATE TABLE T3 (A INT) /*" INT)\nSELECT 1 FROM DUAL --*/'
)
_EMITS_HIDES_SELECT_INTO_IN_STRING = (
    "SELECT 'EMITS (\"' A INTO TABLE T3 FROM DUAL --\" INT)' FROM DUAL"
)

# Exasol ends a block comment at the first "*/", so it executes a SELECT INTO here.
# A validator that nests the block comments would see a plain SELECT.
_NESTED_COMMENT_HIDES_SELECT_INTO = (
    'SELECT 1 AS "A" /* /* */ INTO TABLE "S"."T3" FROM DUAL -- */ FROM DUAL'
)


@pytest.mark.parametrize(
    ["query", "expected_result"],
    [
        pytest.param(sample_select_query(), True, id="select"),
        pytest.param(sample_select_into_query(), False, id="select-into"),
        pytest.param(sample_insert_query(), False, id="insert"),
        pytest.param(sample_merge_query(), False, id="merge"),
        pytest.param(sample_create_table_query(), False, id="create-table"),
        pytest.param(sample_export_query(), False, id="export"),
        pytest.param(sample_select_udf_emits_query(), True, id="select-udf-emits"),
        pytest.param(sample_invalid_query(), False, id="invalid"),
        pytest.param(f"{_S1} UNION ALL {_S2}", True, id="union-all"),
        pytest.param(f"{_S1} UNION {_S2}", True, id="union"),
        pytest.param(f"{_S1} INTERSECT {_S2}", True, id="intersect"),
        pytest.param(f"{_S1} MINUS {_S2}", True, id="minus"),
        pytest.param(f"{_S1} EXCEPT {_S2}", True, id="except"),
        pytest.param(
            f"{_S1} UNION ALL {_S2} INTERSECT {_S1} MINUS {_S2}",
            True,
            id="mixed-table-operators",
        ),
        pytest.param(f"({_S1})", True, id="parenthesised-select"),
        pytest.param(
            f"({_S1}) UNION ALL ({_S2}) ORDER BY 1 LIMIT 4",
            True,
            id="table-operator-order-by-limit",
        ),
        pytest.param(
            f"({_S1} ORDER BY 1 LIMIT 4) MINUS ({_S2})",
            True,
            id="operand-order-by-limit",
        ),
        pytest.param(
            f'WITH "C" AS ({_S1}) SELECT * FROM "C" UNION ALL {_S2}',
            True,
            id="cte-union",
        ),
        pytest.param(
            f'WITH "C" AS ({_S1}) (SELECT * FROM "C") UNION ALL ({_S2})',
            True,
            id="cte-parenthesised-operands",
        ),
        pytest.param(
            f'({_S1}) UNION ALL (WITH "C" AS ({_S2}) SELECT * FROM "C")',
            True,
            id="cte-in-operand",
        ),
        pytest.param(
            "SELECT 'MINUS' AS \"MINUS\" FROM DUAL",
            True,
            id="minus-literal-and-identifier",
        ),
        pytest.param(
            f"{_S_INTO} UNION ALL {_S1}", False, id="select-into-left-operand"
        ),
        pytest.param(
            f"{_S1} UNION ALL {_S_INTO}", False, id="select-into-right-operand"
        ),
        pytest.param(
            f"({_S1}) MINUS ({_S_INTO})", False, id="select-into-parenthesised-operand"
        ),
        pytest.param(f"({_S_INTO})", False, id="parenthesised-select-into"),
        pytest.param(
            f'WITH "C" AS ({_S1}) SELECT * INTO TABLE "S"."T3" FROM "C"',
            False,
            id="cte-select-into",
        ),
        pytest.param(f"SELECT * FROM ({_S_INTO})", False, id="select-into-in-subquery"),
        pytest.param(
            f'INSERT INTO "S"."T3" {_S1} UNION ALL {_S2}', False, id="insert-union"
        ),
        pytest.param(f"{_S1} UNION DISTINCT {_S2}", True, id="union-distinct"),
        pytest.param(f"{_S1};", True, id="trailing-semicolon"),
        pytest.param(f"{_S1};;", True, id="double-semicolon"),
        pytest.param(f"{_S1}; -- comment", True, id="trailing-comment"),
        pytest.param("SELECT ';' FROM DUAL", True, id="semicolon-in-literal"),
        pytest.param(f"{_S1}; {_S2}", False, id="two-selects"),
        pytest.param(f'{_S1}; DELETE FROM "S"."T1"', False, id="select-and-delete"),
        pytest.param("", False, id="empty"),
        pytest.param("SELECT 'abc", False, id="unterminated-string"),
        pytest.param(
            _EMITS_HIDES_CREATE_IN_BLOCK_COMMENT,
            False,
            id="emits-hides-create-in-block-comment",
        ),
        pytest.param(
            _EMITS_HIDES_CREATE_IN_LINE_COMMENT,
            False,
            id="emits-hides-create-in-line-comment",
        ),
        pytest.param(
            _EMITS_HIDES_SELECT_INTO_IN_STRING,
            False,
            id="emits-hides-select-into-in-string",
        ),
        pytest.param(
            'SELECT \'EMITS ("--" INT)\' AS "A" FROM DUAL', True, id="emits-in-string"
        ),
        pytest.param(
            'SELECT 1 AS "EMITS (""/*"" INT)" FROM DUAL',
            True,
            id="emits-in-quoted-identifier",
        ),
        pytest.param(
            'SELECT 1 FROM DUAL /* EMITS ("x" INT) */', True, id="emits-in-comment"
        ),
        pytest.param(
            'SELECT "U"(1) emits ("x" INT) FROM DUAL', True, id="emits-lowercase"
        ),
        pytest.param(
            "SELECT 1 FROM DUAL EMITS (;DELETE FROM T3;)",
            False,
            id="emits-not-column-list",
        ),
        pytest.param("SELECT 1 FROM DUAL EMITS (x INT", False, id="emits-unclosed"),
        pytest.param(
            f'SELECT "U"(1) EMITS (x INT) FROM DUAL UNION ALL {_S1}',
            True,
            id="emits-union",
        ),
        pytest.param(
            'SELECT "U"(1) EMITS (x INT) INTO TABLE "S"."T3" FROM DUAL',
            False,
            id="emits-select-into",
        ),
        pytest.param(
            _NESTED_COMMENT_HIDES_SELECT_INTO,
            False,
            id="nested-comment-hides-select-into",
        ),
        pytest.param(
            "SELECT 1 /* a /* b */ FROM DUAL", True, id="comment-opener-in-comment"
        ),
        pytest.param(
            "SELECT 1 /* a /* b */ c */ FROM DUAL", False, id="nested-comment"
        ),
        pytest.param(
            """SELECT * FROM "T" WHERE "URL" REGEXP_LIKE '.*foo.*'""",
            True,
            id="regexp-like",
        ),
        pytest.param(
            """SELECT * FROM "T" WHERE "URL" NOT REGEXP_LIKE '.*foo.*'""",
            True,
            id="not-regexp-like",
        ),
        pytest.param(
            """SELECT * INTO TABLE "T2" FROM "T" WHERE "URL" REGEXP_LIKE 'x'""",
            False,
            id="regexp-like-select-into",
        ),
    ],
)
def test_validate_select_query(query, expected_result):
    """
    The test checks that the query validation recognises as a SELECT statement
    only a query that selects data. There are various forms of valid SQL statements
    that include a subquery. Execution of such statements should not be allowed.

    Currently, the SQLGlot doesn't parse some of the valid queries with specific
    Exasol dialect, for instance MERGE and EXPORT. Frustrating as it is, what matters
    in this case is that such queries are not recognised as valid SQL statements.
    """
    if expected_result:
        validate_select_query(query)
    else:
        with pytest.raises(ValueError):
            validate_select_query(query)


def test_validate_select_query_not_select():
    query = sample_insert_query()
    with pytest.raises(ValueError, match=NOT_SELECT_QUERY_MESSAGE):
        validate_select_query(query)


@pytest.mark.parametrize(
    "query",
    [sample_invalid_query(), "SELECT 'abc"],
    ids=["parse-error", "token-error"],
)
def test_validate_select_query_unparsable(query):
    with pytest.raises(ValueError, match=UNPARSABLE_QUERY_MESSAGE):
        validate_select_query(query)


def test_validate_select_query_multiple_statements():
    query = 'SELECT 1 FROM DUAL; DELETE FROM "S"."T1"'
    with pytest.raises(ValueError, match=MULTIPLE_STATEMENTS_MESSAGE):
        validate_select_query(query)


def test_remove_info_column():
    input_data = [
        {"name": "db_object1", "comment": "this is my first db object"},
        {
            "name": "db_object2",
            "comment": "this is my second db object",
            INFO_COLUMN: "this column should be removed",
        },
    ]
    output_data = remove_info_column(input_data)
    expected_output_data = [
        {"name": "db_object1", "comment": "this is my first db object"},
        {"name": "db_object2", "comment": "this is my second db object"},
    ]
    assert output_data == expected_output_data


def test_execute_meta_query_empty_result():
    connection = _mock_connection()
    connection.execute_query.return_value.fetchall.return_value = []
    config = MagicMock()
    server = ExasolMCPServer(connection=connection, config=config)
    result = server._execute_meta_query("SELECT 1", DBObject)
    assert result == []


def test_statement_to_tabular():
    statement = MagicMock()
    statement.column_names.return_value = ["ID", "NAME"]
    statement.__iter__.return_value = iter([(1, "Alice"), (2, "Bob")])
    result = _statement_to_tabular(statement)
    assert statement.fetch_dict is False
    assert result == QueryResult(
        columns=["ID", "NAME"], rows=[[1, "Alice"], [2, "Bob"]]
    )


def test_statement_to_tabular_empty_result_keeps_columns():
    """
    Columns must come from the cursor metadata, not from the first row, otherwise an
    empty result set would be indistinguishable from "no columns".
    """
    statement = MagicMock()
    statement.column_names.return_value = ["ID", "NAME"]
    statement.fetchall.return_value = []
    result = _statement_to_tabular(statement)
    assert result == QueryResult(columns=["ID", "NAME"], rows=[])


def test_statement_to_tabular_preserves_duplicate_column_names():
    """
    dict(zip(col_names, row)), used for the dict-format output, silently collapses
    same-named columns (e.g. a join on two tables that both have an ID column). The
    tabular path reads rows positionally, so it must preserve both values.
    """
    statement = MagicMock()
    statement.column_names.return_value = ["ID", "ID"]
    statement.__iter__.return_value = iter([(1, 2)])
    result = _statement_to_tabular(statement)
    assert result == QueryResult(columns=["ID", "ID"], rows=[[1, 2]])


def test_execute_query_tabular():
    connection = _mock_connection()
    connection.execute_query.return_value.column_names.return_value = ["ID"]
    connection.execute_query.return_value.__iter__.return_value = iter([(1,), (2,)])
    config = MagicMock()
    config.enable_read_query = True
    config.default_row_limit = None
    server = ExasolMCPServer(connection=connection, config=config)
    result = server.execute_query_tabular("SELECT ID FROM T")
    assert result == QueryResult(columns=["ID"], rows=[[1], [2]])


def test_profile_query_tabular():
    server, connection = _make_profile_server()
    connection.execute_query.return_value.column_names.return_value = ["PART_NAME"]
    connection.execute_query.return_value.__iter__.return_value = iter([("step1",)])
    result = server.profile_query_tabular("SELECT 1")
    assert result == QueryResult(columns=["PART_NAME"], rows=[["step1"]])


def test_execute_query():
    connection = _mock_connection()
    connection.execute_query.return_value.fetchall.return_value = [{"ID": 1}]
    config = MagicMock()
    config.enable_read_query = True
    config.default_row_limit = None
    server = ExasolMCPServer(connection=connection, config=config)
    result = server.execute_query("SELECT ID FROM T")
    assert result == [{"ID": 1}]
    query = connection.execute_query.call_args[0][0]
    assert query == "SELECT ID FROM T"


@pytest.mark.parametrize(
    "default_row_limit, row_limit, expected_query",
    [
        (5, None, "SELECT * FROM (SELECT ID FROM T) LIMIT 5"),
        (5, 100, "SELECT * FROM (SELECT ID FROM T) LIMIT 100"),
    ],
)
def test_execute_query_row_limit(default_row_limit, row_limit, expected_query):
    """
    Test that a configured default_row_limit is applied only when the caller
    omits row_limit, and that an explicit row_limit always takes precedence
    over the default.
    """
    connection = _mock_connection()
    connection.execute_query.return_value.fetchall.return_value = [{"ID": 1}]
    config = MagicMock()
    config.enable_read_query = True
    config.default_row_limit = default_row_limit
    server = ExasolMCPServer(connection=connection, config=config)
    server.execute_query("SELECT ID FROM T", row_limit=row_limit)
    query = connection.execute_query.call_args[0][0]
    assert collapse_spaces(query) == collapse_spaces(expected_query)


@pytest.mark.parametrize(
    "default_row_limit, row_limit, expected_limit",
    [(5, None, 5), (None, 3, 3)],
    ids=["default-row-limit", "row-limit"],
)
@pytest.mark.parametrize("tabular", [False, True], ids=["dict", "tabular"])
def test_execute_query_emits_with_row_limit(
    default_row_limit, row_limit, expected_limit, tabular
):
    """
    Test that a variadic UDF query with the EMITS clause can run with a row limit,
    and that the EMITS clause is passed to the database unchanged.
    """
    connection = _mock_connection()
    connection.execute_query.return_value.fetchall.return_value = []
    connection.execute_query.return_value.column_names.return_value = []
    connection.execute_query.return_value.__iter__.return_value = iter([])
    config = MagicMock()
    config.enable_read_query = True
    config.default_row_limit = default_row_limit
    server = ExasolMCPServer(connection=connection, config=config)
    emits_query = sample_select_udf_emits_query()
    execute = server.execute_query_tabular if tabular else server.execute_query
    execute(emits_query, row_limit=row_limit)
    query = connection.execute_query.call_args[0][0]
    expected_query = f"SELECT * FROM ({emits_query}) LIMIT {expected_limit}"
    assert collapse_spaces(query) == collapse_spaces(expected_query)


def test_list_keywords():
    connection = _mock_connection()
    connection.execute_query.return_value.fetchcol.return_value = ["SELECT", "INSERT"]
    config = MagicMock()
    server = ExasolMCPServer(connection=connection, config=config)
    result = server.list_keywords(reserved=True, letter="S")
    assert result == ["SELECT", "INSERT"]


def test_list_preprocessors():
    connection = _mock_connection()
    connection.execute_query.return_value.fetchall.return_value = []
    connection.execute_query.return_value.fetchval.return_value = "MY_PREPROCESSOR"
    config = MagicMock()
    server = ExasolMCPServer(connection=connection, config=config)
    result = server.list_preprocessors()
    assert result.preprocessors == []
    assert result.current_preprocessor == "MY_PREPROCESSOR"


def test_health_check_healthy():
    connection = _mock_connection()
    connection.execute_query.return_value.fetchval.return_value = 1
    config = MagicMock()
    server = ExasolMCPServer(connection=connection, config=config)
    response = server.health_check()
    assert b'"status":"healthy"' in response.body


def test_health_check_unhealthy():
    connection = MagicMock()
    connection.execute_query.side_effect = RuntimeError("boom")
    config = MagicMock()
    server = ExasolMCPServer(connection=connection, config=config)
    response = server.health_check()
    assert b'"status":"unhealthy"' in response.body


def _column_row(table_name: str, name: str = "COL1") -> dict:
    return {
        "COLUMN_TABLE": table_name,
        "name": name,
        "type": "INTEGER",
        "comment": None,
    }


def _make_table_batch_server(
    meta_rows: list[dict], column_rows: list[dict], constraint_rows: list[dict] | None
) -> tuple[ExasolMCPServer, MagicMock]:
    """
    A server whose mocked connection answers up to 3 sequential `fetchall()` calls
    (table/view metadata, columns, and -- unless `constraint_rows` is None, meaning
    a system schema where constraints aren't queried -- constraints) with the given
    rows, in that order.
    """
    connection = _mock_connection()
    statement = connection.execute_query.return_value
    fetch_results = [meta_rows, column_rows]
    if constraint_rows is not None:
        fetch_results.append(constraint_rows)
    statement.fetchall.side_effect = fetch_results
    config = McpServerSettings()
    server = ExasolMCPServer(connection=connection, config=config)
    return server, connection


def test_describe_tables_batch_returns_list_in_order():
    # DB rows come back in the opposite order of the request, to confirm the
    # output order follows the requested names, not the DB result order.
    meta_rows = [
        {"schema": "MY_SCHEMA", "name": "T2", "comment": None},
        {"schema": "MY_SCHEMA", "name": "T1", "comment": None},
    ]
    column_rows = [_column_row("T1"), _column_row("T2")]
    server, _ = _make_table_batch_server(meta_rows, column_rows, [])
    result = server.describe_tables("MY_SCHEMA", ["T1", "T2"])
    assert [t.name for t in result] == ["T1", "T2"]


def test_describe_tables_batch_missing_name_raises():
    meta_rows = [{"schema": "MY_SCHEMA", "name": "T1", "comment": None}]
    column_rows = [_column_row("T1")]
    server, _ = _make_table_batch_server(meta_rows, column_rows, [])
    with pytest.raises(ValueError, match="MY_SCHEMA.MISSING not found"):
        server.describe_tables("MY_SCHEMA", ["T1", "MISSING"])


def test_describe_tables_batch_no_columns_raises():
    # Exasol tables always have at least one column, so an empty columns
    # result for a table that was found must surface as an error, not be
    # silently treated as a table with zero columns.
    meta_rows = [{"schema": "MY_SCHEMA", "name": "T1", "comment": None}]
    server, _ = _make_table_batch_server(meta_rows, [], [])
    with pytest.raises(ValueError, match="Failed to retrieve columns .* MY_SCHEMA.T1"):
        server.describe_tables("MY_SCHEMA", ["T1"])


def test_describe_tables_batch_issues_three_queries():
    table_names = [f"T{i}" for i in range(5)]
    meta_rows = [
        {"schema": "MY_SCHEMA", "name": name, "comment": None} for name in table_names
    ]
    column_rows = [_column_row(name) for name in table_names]
    server, connection = _make_table_batch_server(meta_rows, column_rows, [])
    server.describe_tables("MY_SCHEMA", table_names)
    # One batched query each for table/view metadata, columns, and constraints,
    # regardless of the number of tables requested.
    assert connection.execute_query.call_count == 3


def test_describe_tables_batch_system_schema_issues_two_queries():
    meta_rows = [{"schema": "SYS", "name": "T1", "comment": None}]
    column_rows = [_column_row("T1")]
    server, connection = _make_table_batch_server(meta_rows, column_rows, None)
    result = server.describe_tables("SYS", ["T1"])
    # Only metadata and columns are queried; constraints aren't tracked for
    # system schemas, so describe_tables skips that query entirely.
    assert connection.execute_query.call_count == 2
    assert result[0].constraints is None


def test_describe_tables_empty_list_returns_empty_no_query():
    connection = _mock_connection()
    config = MagicMock()
    server = ExasolMCPServer(connection=connection, config=config)
    result = server.describe_tables("MY_SCHEMA", [])
    assert result == []
    connection.execute_query.assert_not_called()


def test_describe_tables_batch_duplicate_name_in_request():
    meta_rows = [{"schema": "MY_SCHEMA", "name": "T1", "comment": None}]
    column_rows = [_column_row("T1")]
    server, _ = _make_table_batch_server(meta_rows, column_rows, [])
    result = server.describe_tables("MY_SCHEMA", ["T1", "T1"])
    assert [t.name for t in result] == ["T1", "T1"]


@pytest.mark.parametrize("case_sensitive", [True, False])
def test_describe_tables_batch_keeps_case_variants_apart(case_sensitive):
    """
    Tables whose names differ only in case are described separately, each with its
    own columns, regardless of the `case_sensitive` setting.
    """
    connection = _mock_connection()
    statement = connection.execute_query.return_value
    statement.fetchall.side_effect = [
        [
            {"schema": "MY_SCHEMA", "name": "t1", "comment": None},
            {"schema": "MY_SCHEMA", "name": "T1", "comment": None},
        ],
        [_column_row("t1", "lower_col"), _column_row("T1", "UPPER_COL")],
        [],
    ]
    server = ExasolMCPServer(
        connection=connection, config=McpServerSettings(case_sensitive=case_sensitive)
    )
    result = server.describe_tables("MY_SCHEMA", ["T1", "t1"])
    assert [(t.name, [c.name for c in t.columns]) for t in result] == [
        ("T1", ["UPPER_COL"]),
        ("t1", ["lower_col"]),
    ]


def test_describe_tables_batch_requires_exact_name():
    server, _ = _make_table_batch_server([], [], [])
    with pytest.raises(ValueError, match="MY_SCHEMA.t1 not found"):
        server.describe_tables("MY_SCHEMA", ["t1"])


def test_describe_system_table_returns_single_object():
    # describe_system_table/describe_statistics_table delegate to describe_tables,
    # so a system schema means constraints aren't queried (constraint_rows=None).
    meta_rows = [{"schema": "SYS", "name": "EXA_ALL_COLUMNS", "comment": None}]
    column_rows = [_column_row("EXA_ALL_COLUMNS")]
    server, _ = _make_table_batch_server(meta_rows, column_rows, None)
    result = server.describe_system_table("EXA_ALL_COLUMNS")
    assert isinstance(result, DBTable)
    assert result.schema == "SYS"
    assert result.name == "EXA_ALL_COLUMNS"


def test_describe_statistics_table_returns_single_object():
    meta_rows = [
        {"schema": "EXA_STATISTICS", "name": "EXA_DBA_SESSIONS", "comment": None}
    ]
    column_rows = [_column_row("EXA_DBA_SESSIONS")]
    server, _ = _make_table_batch_server(meta_rows, column_rows, None)
    result = server.describe_statistics_table("EXA_DBA_SESSIONS")
    assert isinstance(result, DBTable)
    assert result.schema == "EXA_STATISTICS"
    assert result.name == "EXA_DBA_SESSIONS"


@pytest.mark.parametrize("schema_name", ["SYS", "EXA_STATISTICS"])
def test_describe_tables_system_table_name_ignores_case(schema_name):
    # System tables can't have case variants, so their names are matched
    # ignoring the case.
    meta_rows = [{"schema": schema_name, "name": "EXA_TABLE", "comment": None}]
    column_rows = [_column_row("EXA_TABLE")]
    server, connection = _make_table_batch_server(meta_rows, column_rows, None)
    result = server.describe_tables(schema_name, ["exa_table"])
    assert [t.name for t in result] == ["EXA_TABLE"]
    queries = [call.args[0] for call in connection.execute_query.call_args_list]
    assert all("'EXA_TABLE'" in query for query in queries)


def test_describe_system_table_not_found_names_requested_table():
    server, _ = _make_table_batch_server([], [], None)
    with pytest.raises(ValueError, match="SYS.exa_missing not found"):
        server.describe_system_table("exa_missing")


def test_describe_tables_lowercase_sys_is_user_schema():
    # A user schema can be named "sys"; it is not mistaken for the system schema.
    meta_rows = [{"schema": "sys", "name": "t1", "comment": None}]
    column_rows = [_column_row("t1")]
    server, connection = _make_table_batch_server(meta_rows, column_rows, [])
    result = server.describe_tables("sys", ["t1"])
    assert [t.name for t in result] == ["t1"]
    assert "EXA_SYSCAT" not in connection.execute_query.call_args_list[0].args[0]


def test_describe_system_table_not_found_raises():
    server, _ = _make_table_batch_server([], [], None)
    with pytest.raises(ValueError, match="SYS.MISSING not found"):
        server.describe_system_table("MISSING")


def test_describe_functions_batch_returns_list_in_order():
    connection = _mock_connection()
    config = MagicMock()
    server = ExasolMCPServer(connection=connection, config=config)

    def describe_many(
        schema_name: str, func_names: list[str]
    ) -> list[DBReturnFunction]:
        return [
            DBReturnFunction(
                schema=schema_name, name=name, comment=None, input=[], returns="INTEGER"
            )
            for name in func_names
        ]

    with patch(
        "exasol.ai.mcp.server.tools.mcp_server.FuncParameterParser"
    ) as parser_cls:
        parser_cls.return_value.describe_many.side_effect = describe_many
        result = server.describe_functions("MY_SCHEMA", ["F1", "F2"])

    assert [f.name for f in result] == ["F1", "F2"]


def test_describe_functions_batch_missing_name_raises():
    connection = _mock_connection()
    config = MagicMock()
    server = ExasolMCPServer(connection=connection, config=config)

    def describe_many(
        schema_name: str, func_names: list[str]
    ) -> list[DBReturnFunction]:
        raise ValueError(f"The function or script {schema_name}.MISSING not found.")

    with patch(
        "exasol.ai.mcp.server.tools.mcp_server.FuncParameterParser"
    ) as parser_cls:
        parser_cls.return_value.describe_many.side_effect = describe_many
        with pytest.raises(ValueError, match="MY_SCHEMA.MISSING not found"):
            server.describe_functions("MY_SCHEMA", ["F1", "MISSING"])


def test_describe_functions_batch_issues_one_query():
    connection = _mock_connection()
    connection.execute_query.return_value.fetchall.return_value = []
    config = McpServerSettings()
    server = ExasolMCPServer(connection=connection, config=config)
    with pytest.raises(ValueError):
        server.describe_functions("MY_SCHEMA", ["F1", "F2", "F3"])
    assert connection.execute_query.call_count == 1


def test_describe_functions_empty_list_returns_empty_no_query():
    connection = _mock_connection()
    config = MagicMock()
    server = ExasolMCPServer(connection=connection, config=config)
    result = server.describe_functions("MY_SCHEMA", [])
    assert result == []
    connection.execute_query.assert_not_called()


def test_describe_scripts_batch_returns_list_in_order():
    connection = _mock_connection()
    config = MagicMock()
    server = ExasolMCPServer(connection=connection, config=config)

    def describe_many(
        schema_name: str, func_names: list[str]
    ) -> list[DBReturnFunction | DBEmitFunction]:
        return [
            DBReturnFunction(
                schema=schema_name, name=name, comment=None, input=[], returns="INTEGER"
            )
            for name in func_names
        ]

    with patch(
        "exasol.ai.mcp.server.tools.mcp_server.ScriptParameterParser"
    ) as parser_cls:
        parser_cls.return_value.describe_many.side_effect = describe_many
        result = server.describe_scripts("MY_SCHEMA", ["S1", "S2"])

    assert [s.name for s in result] == ["S1", "S2"]


def test_describe_scripts_batch_missing_name_raises():
    connection = _mock_connection()
    config = MagicMock()
    server = ExasolMCPServer(connection=connection, config=config)

    def describe_many(
        schema_name: str, func_names: list[str]
    ) -> list[DBReturnFunction | DBEmitFunction]:
        raise ValueError(f"The function or script {schema_name}.MISSING not found.")

    with patch(
        "exasol.ai.mcp.server.tools.mcp_server.ScriptParameterParser"
    ) as parser_cls:
        parser_cls.return_value.describe_many.side_effect = describe_many
        with pytest.raises(ValueError, match="MY_SCHEMA.MISSING not found"):
            server.describe_scripts("MY_SCHEMA", ["S1", "MISSING"])


def test_describe_scripts_batch_all_names_missing_issues_one_query():
    # No rows come back for any of the requested names, so every one of them
    # is "missing" and describe_scripts must raise -- but the single batched
    # metadata query should still have been issued only once for all three
    # names, not once per name.
    connection = _mock_connection()
    connection.execute_query.return_value.fetchall.return_value = []
    config = McpServerSettings()
    server = ExasolMCPServer(connection=connection, config=config)
    with pytest.raises(ValueError, match="MY_SCHEMA.S1 not found"):
        server.describe_scripts("MY_SCHEMA", ["S1", "S2", "S3"])
    assert connection.execute_query.call_count == 1


def test_describe_scripts_empty_list_returns_empty_no_query():
    connection = _mock_connection()
    config = MagicMock()
    server = ExasolMCPServer(connection=connection, config=config)
    result = server.describe_scripts("MY_SCHEMA", [])
    assert result == []
    connection.execute_query.assert_not_called()


def _make_summarize_server() -> tuple[ExasolMCPServer, MagicMock]:
    connection = _mock_connection()
    statement = connection.execute_query.return_value
    statement.fetchone.return_value = {"ROW_COUNT": 2}
    statement.fetchcol.return_value = [1, 2]
    statement.fetchall.return_value = [{"id": 1}, {"id": 2}]
    config = McpServerSettings(enable_summarize_table=True)
    server = ExasolMCPServer(connection=connection, config=config)
    columns = [DBColumn(name="id", type="DECIMAL(18,0)", comment=None)]
    server._fetch_columns = MagicMock(return_value={"MY_TABLE": columns})
    server._get_table_comment = MagicMock(return_value="a comment")
    return server, connection


def test_summarize_table():
    server, _ = _make_summarize_server()
    result = server.summarize_table("MY_SCHEMA", "MY_TABLE")
    assert result.schema == "MY_SCHEMA"
    assert result.comment == "a comment"
    assert result.row_count == 2
    assert result.sample == [{"id": 1}, {"id": 2}]


def test_summarize_table_tabular():
    server, _ = _make_summarize_server()
    result = server.summarize_table_tabular("MY_SCHEMA", "MY_TABLE")
    assert result.comment == "a comment"
    assert result.row_count == 2
    assert result.sample == QueryResult(columns=["id"], rows=[[1], [2]])


@pytest.mark.parametrize(
    ["sql_type", "expected"],
    [
        ("DECIMAL(18,0)", True),
        ("NUMERIC(10,2)", True),
        ("DOUBLE", True),
        ("DOUBLE PRECISION", True),
        ("FLOAT", True),
        ("INTEGER", True),
        ("INT", True),
        ("BIGINT", True),
        ("SMALLINT", True),
        ("TINYINT", True),
        ("NUMBER", True),
        ("VARCHAR(100) UTF8", False),
        ("CHAR(10)", False),
        ("DATE", False),
        ("TIMESTAMP", False),
        ("BOOLEAN", False),
    ],
)
def test_is_numeric_type(sql_type, expected):
    assert _is_numeric_type(sql_type) == expected


def _make_table_ref() -> exp.Table:
    return exp.Table(
        this=exp.Identifier(this="my_table", quoted=True),
        db=exp.Identifier(this="my_schema", quoted=True),
    )


def test_build_stats_query_mixed_columns():
    columns = [
        DBColumn(name="id", type="DECIMAL(18,0)", comment=None),
        DBColumn(name="label", type="VARCHAR(100) UTF8", comment=None),
    ]
    query = collapse_spaces(_build_stats_query(_make_table_ref(), columns))
    expected_query = collapse_spaces("""
        SELECT
            COUNT(*) AS ROW_COUNT,
            COUNT(DISTINCT "T"."id") AS DISTINCT_0,
            MIN("T"."id") AS MIN_0,
            MAX("T"."id") AS MAX_0,
            COUNT(*) - COUNT("T"."id") AS NULL_COUNT_0,
            COUNT(DISTINCT "T"."label") AS DISTINCT_1,
            COUNT(*) - COUNT("T"."label") AS NULL_COUNT_1
        FROM "my_schema"."my_table" AS "T"
    """)
    assert query == expected_query


def test_build_stats_query_all_non_numeric():
    columns = [
        DBColumn(name="a", type="VARCHAR(10)", comment=None),
        DBColumn(name="b", type="DATE", comment=None),
    ]
    query = collapse_spaces(_build_stats_query(_make_table_ref(), columns))
    expected_query = collapse_spaces("""
        SELECT
            COUNT(*) AS ROW_COUNT,
            COUNT(DISTINCT "T"."a") AS DISTINCT_0,
            COUNT(*) - COUNT("T"."a") AS NULL_COUNT_0,
            COUNT(DISTINCT "T"."b") AS DISTINCT_1,
            COUNT(*) - COUNT("T"."b") AS NULL_COUNT_1
        FROM "my_schema"."my_table" AS "T"
    """)
    assert query == expected_query


def test_build_stats_query_column_named_like_alias():
    """
    A column named like one of the output aliases must be read from the table. It
    must not be turned into a reference to the alias.
    """
    columns = [DBColumn(name="ROW_COUNT", type="VARCHAR(10)", comment=None)]
    query = collapse_spaces(_build_stats_query(_make_table_ref(), columns))
    expected_query = collapse_spaces("""
        SELECT
            COUNT(*) AS ROW_COUNT,
            COUNT(DISTINCT "T"."ROW_COUNT") AS DISTINCT_0,
            COUNT(*) - COUNT("T"."ROW_COUNT") AS NULL_COUNT_0
        FROM "my_schema"."my_table" AS "T"
    """)
    assert query == expected_query


def test_build_top_values_query():
    col = DBColumn(name="country", type="VARCHAR(100) UTF8", comment=None)
    query = collapse_spaces(_build_top_values_query(_make_table_ref(), col, 5))
    expected_query = collapse_spaces("""
        SELECT "country"
        FROM "my_schema"."my_table"
        WHERE NOT "country" IS NULL
        GROUP BY "country"
        ORDER BY COUNT(*) DESC
        LIMIT 5
    """)
    assert query == expected_query


def test_build_column_summaries_with_data():
    columns = [
        DBColumn(name="id", type="DECIMAL(18,0)", comment=None),
        DBColumn(name="label", type="VARCHAR(100) UTF8", comment="a label"),
    ]
    stats_row = {
        "ROW_COUNT": 10,
        "DISTINCT_0": 5,
        "MIN_0": 1,
        "MAX_0": 10,
        "NULL_COUNT_0": 0,
        "DISTINCT_1": 3,
        "NULL_COUNT_1": 2,
    }
    top_values = [[1, 2, 3], ["x", "y", "z"]]

    summaries = _build_column_summaries(columns, stats_row, top_values)

    assert len(summaries) == 2
    assert summaries[0].name == "id"
    assert summaries[0].distinct_count == 5
    assert summaries[0].min == "1"
    assert summaries[0].max == "10"
    assert summaries[0].top_values == [1, 2, 3]
    assert summaries[0].has_nulls is False
    assert summaries[0].null_percentage == 0
    assert summaries[1].name == "label"
    assert summaries[1].comment == "a label"
    assert summaries[1].distinct_count == 3
    assert summaries[1].min is None
    assert summaries[1].max is None
    assert summaries[1].top_values == ["x", "y", "z"]
    assert summaries[1].has_nulls is True
    assert summaries[1].null_percentage == 20


def test_build_column_summaries_empty_table():
    columns = [DBColumn(name="id", type="DECIMAL(18,0)", comment=None)]
    stats_row = {
        "ROW_COUNT": 0,
        "DISTINCT_0": 0,
        "MIN_0": None,
        "MAX_0": None,
        "NULL_COUNT_0": 0,
    }

    summaries = _build_column_summaries(columns, stats_row, [[]])

    assert summaries[0].distinct_count == 0
    assert summaries[0].min is None
    assert summaries[0].max is None
    assert summaries[0].top_values == []
    assert summaries[0].has_nulls is False
    assert summaries[0].null_percentage == 0


def test_build_column_summaries_no_stats_row():
    columns = [DBColumn(name="id", type="DECIMAL(18,0)", comment=None)]

    summaries = _build_column_summaries(columns, None, [[]])

    assert summaries[0].distinct_count == 0
    assert summaries[0].min is None
    assert summaries[0].max is None
    assert summaries[0].top_values == []
    assert summaries[0].has_nulls is False
    assert summaries[0].null_percentage == 0


def test_build_preview_query():
    query = 'SELECT * FROM "MY_SCHEMA"."MY_TABLE"'
    sql = collapse_spaces(_build_preview_query(query, 10))
    expected = collapse_spaces(f"SELECT * FROM ({query}) LIMIT 10")
    assert sql == expected


def test_build_preview_query_preserves_inner_query():
    query = 'SELECT "A", "B" FROM "S"."T" WHERE "X" > 0 ORDER BY "A"'
    sql = collapse_spaces(_build_preview_query(query, 1))
    expected = collapse_spaces(f"SELECT * FROM ({query}) LIMIT 1")
    assert sql == expected


@pytest.mark.parametrize(
    ["query", "expected_inner_query"],
    [
        (
            'SELECT "A" FROM "T1" UNION ALL SELECT "B" FROM "T2"',
            'SELECT "A" FROM "T1" UNION ALL SELECT "B" FROM "T2"',
        ),
        (
            'SELECT "A" FROM "T1" MINUS SELECT "B" FROM "T2"',
            'SELECT "A" FROM "T1" MINUS SELECT "B" FROM "T2"',
        ),
        (
            'SELECT "A" FROM "T1" EXCEPT SELECT "B" FROM "T2"',
            'SELECT "A" FROM "T1" EXCEPT SELECT "B" FROM "T2"',
        ),
        ('(SELECT "A" FROM "T1")', '(SELECT "A" FROM "T1")'),
    ],
    ids=["union-all", "minus", "except", "parenthesised-select"],
)
def test_build_preview_query_table_operators(query, expected_inner_query):
    sql = collapse_spaces(_build_preview_query(query, 5))
    expected = collapse_spaces(f"SELECT * FROM ({expected_inner_query}) LIMIT 5")
    assert sql == expected


@pytest.mark.parametrize(
    ["query", "expected_inner_query"],
    [
        (sample_select_udf_emits_query(), sample_select_udf_emits_query().rstrip()),
        (
            "SELECT NVL(NULL, 1), DECODE(1, 1, 'a', 'b') FROM DUAL",
            "SELECT NVL(NULL, 1), DECODE(1, 1, 'a', 'b') FROM DUAL",
        ),
        ("SELECT 1 FROM DUAL;", "SELECT 1 FROM DUAL"),
        ("SELECT 1 FROM DUAL ; ;\n", "SELECT 1 FROM DUAL"),
        ("SELECT 1 FROM DUAL; -- comment", "SELECT 1 FROM DUAL"),
        ("SELECT 1 FROM DUAL -- comment", "SELECT 1 FROM DUAL"),
        ("SELECT 1 FROM DUAL /* ; */ ;", "SELECT 1 FROM DUAL"),
        ("SELECT ';' FROM \"T;\"", "SELECT ';' FROM \"T;\""),
        (
            "SELECT 1 -- comment\nFROM DUAL",
            "SELECT 1 -- comment\nFROM DUAL",
        ),
        ("SELECT 'äöü€' FROM \"Tä\";", "SELECT 'äöü€' FROM \"Tä\""),
    ],
    ids=[
        "emits",
        "functions-not-rewritten",
        "semicolon",
        "multiple-semicolons",
        "semicolon-comment",
        "trailing-comment",
        "semicolon-in-comment",
        "semicolon-in-literals",
        "inner-comment",
        "non-ascii",
    ],
)
def test_build_preview_query_inserts_query_verbatim(query, expected_inner_query):
    sql = _build_preview_query(query, 7)
    assert sql == f"SELECT * FROM (\n{expected_inner_query}\n) LIMIT 7"


def test_build_preview_query_empty_query():
    with pytest.raises(ValueError, match="not a SELECT statement"):
        _build_preview_query(" ; -- comment", 7)


_PROFILE_TABLE_SQL = "EXA_STATISTICS.EXA_USER_PROFILE_LAST_DAY"
_PROFILE_COLS_SQL = (
    "PART_NAME, PART_INFO, OBJECT_SCHEMA, OBJECT_NAME, OBJECT_ROWS, DURATION, CPU"
)


def test_build_profile_select():
    sql = collapse_spaces(_build_profile_select("SELECT 1"))
    expected = collapse_spaces(f"""
        SELECT {_PROFILE_COLS_SQL}
        FROM {_PROFILE_TABLE_SQL}
        WHERE SESSION_ID = CURRENT_SESSION AND STMT_ID = (
            SELECT MAX(STMT_ID) FROM {_PROFILE_TABLE_SQL}
            WHERE SESSION_ID = CURRENT_SESSION AND STMT_ID < CURRENT_STATEMENT AND COMMAND_CLASS = 'DQL'
        )
        ORDER BY PART_ID
    """)
    assert sql == expected


def _make_profile_server():
    connection = _mock_connection()
    connection.execute_query.return_value.fetchall.return_value = []
    config = MagicMock()
    config.enable_query_profiling = True
    server = ExasolMCPServer(connection=connection, config=config)
    return server, connection


def test_profile_query_turns_profiling_on_and_off():
    """
    Tests that profiling is always turned on, and off before the profile select, in
    one call, with no status check, and also turned off in the cleanup, which runs
    if a statement fails.
    """
    server, connection = _make_profile_server()
    server.profile_query("SELECT 1")
    (call,) = connection.execute_query.call_args_list
    statements = call.args[0]
    assert statements[:4] == [
        _PROFILE_ON,
        "SELECT 1",
        "FLUSH STATISTICS",
        _PROFILE_OFF,
    ]
    assert call.kwargs["cleanup_queries"] == [_PROFILE_OFF]


def test_build_list_preprocessors_query():
    sql = collapse_spaces(_build_list_preprocessors_query())
    expected = collapse_spaces("""
        SELECT
            "SCRIPT_SCHEMA" AS "schema",
            "SCRIPT_NAME" AS "name",
            "SCRIPT_COMMENT" AS "comment"
        FROM "SYS"."EXA_ALL_SCRIPTS"
        WHERE "SCRIPT_TYPE" = 'PREPROCESSOR'
        ORDER BY "SCRIPT_SCHEMA" NULLS FIRST, "SCRIPT_NAME" NULLS FIRST
    """)
    assert sql == expected


def test_build_current_preprocessor_query():
    sql = collapse_spaces(_build_current_preprocessor_query())
    expected = collapse_spaces("""
        SELECT "SESSION_VALUE"
        FROM "SYS"."EXA_PARAMETERS"
        WHERE "PARAMETER_NAME" = 'SQL_PREPROCESSOR_SCRIPT'
    """)
    assert sql == expected


@pytest.mark.parametrize(
    ("schema_name", "script_name", "expected_name"),
    [
        ("MY_SCHEMA", "MY_PREPROCESSOR", '"MY_SCHEMA"."MY_PREPROCESSOR"'),
        ("my_Schema", "my_Preprocessor", '"my_Schema"."my_Preprocessor"'),
        ('MY"SCHEMA', 'MY"PREPROCESSOR"', '"MY""SCHEMA"."MY""PREPROCESSOR"""'),
    ],
    ids=["upper-case", "mixed-case", "double-quotes"],
)
def test_build_set_preprocessor_query(schema_name, script_name, expected_name):
    sql = _build_set_preprocessor_query(schema_name, script_name)
    assert sql == f"ALTER SESSION SET SQL_PREPROCESSOR_SCRIPT = {expected_name}"


def test_create_query_elicitation_type():
    response_type = create_query_elicitation_type("DROP TABLE T")
    assert response_type().sql == "DROP TABLE T"
    assert response_type(sql="DROP TABLE T2").sql == "DROP TABLE T2"


@pytest.mark.parametrize(
    "accepted_query, expected_result",
    [
        ("DROP TABLE T", None),
        ("DROP TABLE T2", "DROP TABLE T2"),
    ],
    ids=["unchanged", "changed"],
)
def test_execute_accepted_write_query(accepted_query, expected_result):
    connection = MagicMock()
    server = ExasolMCPServer(connection=connection, config=MagicMock())
    result = server._execute_accepted_write_query(accepted_query, "DROP TABLE T")
    assert result == expected_result
    connection.execute_query.assert_called_once_with(accepted_query, snapshot=False)
