import re
from collections.abc import Callable
from functools import cache
from typing import (
    Annotated,
    Any,
    TypeVar,
    cast,
)

import exasol.bucketfs as bfs
from fastmcp import (
    Context,
    FastMCP,
)
from mcp.types import InputRequiredResult
from pydantic import (
    BaseModel,
    Field,
)
from pyexasol import ExaStatement
from sqlglot import (
    exp,
    parse,
)
from sqlglot.dialects.exasol import Exasol
from sqlglot.errors import (
    ParseError,
    TokenError,
)
from sqlglot.tokens import (
    Token,
    TokenType,
)
from starlette.responses import JSONResponse

from exasol.ai.mcp.server.connection.db_connection import (
    DbConnection,
    fetchall,
    fetchcol,
    fetchone,
    fetchval,
)
from exasol.ai.mcp.server.setup.server_settings import McpServerSettings
from exasol.ai.mcp.server.tools.bucketfs_tools import BucketFsTools
from exasol.ai.mcp.server.tools.elicitation import (
    is_input_required_era,
    raise_if_not_accepted,
    read_input,
    request_input,
)
from exasol.ai.mcp.server.tools.meta_query import (
    INFO_COLUMN,
    ExasolMetaQuery,
    MetaType,
    SysInfoType,
    is_system_schema,
)
from exasol.ai.mcp.server.tools.parameter_parser import (
    FuncParameterParser,
    ScriptParameterParser,
)
from exasol.ai.mcp.server.tools.parameter_pattern import (
    parameter_list_pattern,
    regex_flags,
)
from exasol.ai.mcp.server.tools.schema.db_output_schema import (
    COMMENT_FIELD,
    NAME_FIELD,
    SCHEMA_FIELD,
    DBColumn,
    DBColumnSummary,
    DBConstraint,
    DBEmitFunction,
    DBObject,
    DBPreprocessorList,
    DBReturnFunction,
    DBTable,
    DBTableSummary,
    DBTableSummaryTabular,
    QualifiedDBObject,
    QueryResult,
    SQLTypeInfo,
)
from exasol.ai.mcp.server.utils.keyword_search import keyword_filter
from exasol.ai.mcp.server.version import __version__

SchemaNameArg = Annotated[str, Field(description="Name of the database schema")]

_EXACT_NAME_HINT = "Use the exact, case-sensitive name, as returned by the {tools}."
_LIST_OR_FIND_TOOLS = "list or find tools"
_EXACT_NAMES_HINT = (
    "Use the exact, case-sensitive names, as returned by the list or find tools."
)

ExactSchemaNameArg = Annotated[
    str,
    Field(
        description="Name of the database schema. "
        + _EXACT_NAME_HINT.format(tools=_LIST_OR_FIND_TOOLS)
    ),
]

OptionalSchemaNameArg = Annotated[
    str | None,
    Field(
        description=(
            "An optional name of the database schema. "
            "If specified, restricts the search to objects in this schema."
        ),
        default="",
    ),
]

KeywordsArg = Annotated[
    list[str],
    Field(
        description=(
            "The list of keywords to rank and filter the result. "
            "The tool is looking for these keywords in the database object "
            "names and comments. "
            "The list should include common inflections of each keyword."
        )
    ),
]

TableNameArg = Annotated[
    str,
    Field(
        description="Name of the table or view. "
        + _EXACT_NAME_HINT.format(tools=_LIST_OR_FIND_TOOLS)
        + " Only in the system schemas SYS and EXA_STATISTICS, the case of the "
        "table name doesn't matter."
    ),
]

SystemTableNameArg = Annotated[
    str,
    Field(
        description=(
            "Name of the table or view, as returned by the list tool. "
            "The case doesn't matter."
        )
    ),
]

TableNamesArg = Annotated[
    list[str],
    Field(
        description=(
            "Names of the tables and/or views to describe. Pass every table or "
            "view you need in a single call instead of calling this tool once "
            "per name. " + _EXACT_NAMES_HINT + " Only in the system schemas SYS "
            "and EXA_STATISTICS, the case of the table names doesn't matter."
        )
    ),
]

FunctionNamesArg = Annotated[
    list[str],
    Field(
        description=(
            "Names of the functions to describe. Pass every function you need "
            "in a single call instead of calling this tool once per name. "
            + _EXACT_NAMES_HINT
        )
    ),
]

PreprocessorScriptNameArg = Annotated[
    str,
    Field(
        description="Name of the preprocessor script. "
        + _EXACT_NAME_HINT.format(tools="list tool")
    ),
]

QueryArg = Annotated[
    str,
    Field(
        description=(
            "SQL Query. "
            "In an query, the names of database objects, such as schemas, "
            "tables and columns should be enclosed in double quotes. "
            "A reference to a table or function should include a reference to its schema. "
            "The SELECT column list cannot have both the * and explicit column names."
        )
    ),
]

RowLimitArg = Annotated[
    int | None,
    Field(
        description=(
            "If specified, wraps the query in SELECT * FROM (<query>) LIMIT <row_limit> "
            "to preview a sample of results without fetching all rows. If omitted, the "
            "server's configured default_row_limit setting (if any) is applied instead."
        ),
        default=None,
        ge=1,
    ),
]

SampleSizeArg = Annotated[
    int,
    Field(
        description="Number of sample rows to include in the result",
        default=10,
        ge=1,
        le=100,
    ),
]

TopValuesArg = Annotated[
    int,
    Field(
        description="Number of most common distinct values to return per column",
        default=5,
        ge=1,
        le=100,
    ),
]

M = TypeVar("M", bound=BaseModel)
T = TypeVar("T")

WRITE_QUERY_MESSAGE = (
    "The following Data Definition or Data Manipulation query will be "
    "executed if permitted. Please review the query carefully to ensure "
    "it will not cause unintended changes in the data. Modify the query "
    "if need. Finally, accept or decline the query execution."
)


def create_query_elicitation_type(query: str) -> type[BaseModel]:
    """
    Creates the response type for the write query elicitation, with the query
    as the default value of its only field.
    """

    class QueryElicitation(BaseModel):
        sql: str = Field(default=query)

    return QueryElicitation


class ExtendedExasolDialect(Exasol):
    """
    The SQLGlot Exasol dialect, extended with the Exasol syntax that SQLGlot misses.
    Use it for parsing a user query everywhere the server parses one.
    """

    class Tokenizer(Exasol.Tokenizer):
        """
        Adds the Exasol keywords missing in the SQLGlot Exasol tokenizer, and reads
        the comments the way Exasol does.
        """

        # Exasol doesn't nest block comments: a comment ends at the first "*/".
        # Otherwise, the server would see different comment boundaries from the
        # database's, and could validate a different statement from the executed one.
        NESTED_COMMENTS = False

        KEYWORDS = {
            **Exasol.Tokenizer.KEYWORDS,
            # MINUS is the Exasol alias of the EXCEPT table operator.
            "MINUS": TokenType.EXCEPT,
        }


NOT_SELECT_QUERY_MESSAGE = "The query is not a SELECT statement."
UNPARSABLE_QUERY_MESSAGE = (
    "The query could not be parsed. It may be invalid or use syntax that "
    "the query validator does not support."
)
MULTIPLE_STATEMENTS_MESSAGE = "The query must be a single statement."


@cache
def _get_emits_pattern() -> re.Pattern:
    """The RE pattern of an EMITS clause with the list of the output columns."""
    pattern = rf"EMITS\s*\({parameter_list_pattern}\)"
    return re.compile(pattern, flags=regex_flags)


def _match_parens(tokens: list[Token]) -> dict[int, int]:
    """
    Maps the index of each opening parenthesis token to the index of the token that
    closes it. An opening parenthesis that is never closed is not in the map.
    """
    matches: dict[int, int] = {}
    open_indices: list[int] = []
    for index, token in enumerate(tokens):
        if token.token_type == TokenType.L_PAREN:
            open_indices.append(index)
        elif token.token_type == TokenType.R_PAREN and open_indices:
            matches[open_indices.pop()] = index
    return matches


def _remove_emits_clauses(query: str) -> str:
    """
    Removes the EMITS clauses of the variadic UDF calls, which SQLGlot doesn't
    understand, so that the rest of the query can be parsed.

    The clauses are found in the query tokens, not in the raw text. An EMITS inside
    a comment, a string literal or a quoted identifier is not a token, so it stays.
    A clause runs from the EMITS keyword to its closing parenthesis, and is removed
    only if it is a list of the output columns. It is replaced with a space. This
    cuts only whole tokens and doesn't glue the neighbouring ones together, so the
    rest of the query reads the same as before, e.g. no comment or string starts or
    ends elsewhere.
    """
    tokens = ExtendedExasolDialect().tokenize(query)
    paren_matches = _match_parens(tokens)
    spans: list[tuple[int, int]] = []
    for index, token in enumerate(tokens):
        close_index = paren_matches.get(index + 1)
        if (
            token.token_type == TokenType.VAR
            and token.text.upper() == "EMITS"
            and close_index is not None
        ):
            start, end = token.start, tokens[close_index].end + 1
            if _get_emits_pattern().fullmatch(query, start, end):
                spans.append((start, end))
    for start, end in reversed(spans):
        query = f"{query[:start]} {query[end:]}"
    return query


def _parse_statements(query: str) -> list[exp.Expression]:
    """
    Parses all statements in the query. Skips the empty statements, such as the
    ones after a trailing semicolon.
    """
    return [
        statement
        for statement in parse(query, read=ExtendedExasolDialect)
        if statement is not None and not isinstance(statement, exp.Semicolon)
    ]


def _is_select_query(node: exp.Expression) -> bool:
    """
    Checks that the query is a SELECT, or the SELECTs combined with the table
    operators (UNION [ALL], INTERSECT, MINUS/EXCEPT), possibly in parentheses.
    """
    if isinstance(node, exp.Subquery):
        return _is_select_query(node.this)
    if isinstance(node, exp.SetOperation):
        return _is_select_query(node.this) and _is_select_query(node.expression)
    if isinstance(node, exp.Select):
        return node.args.get("into") is None
    return False


def _has_data_modification(node: exp.Expression) -> bool:
    """
    Checks if any part of the query, e.g. a CTE, modifies the data.
    """
    if node.find(exp.DML, exp.Create, exp.Drop, exp.Alter):
        return True
    return any(select.args.get("into") for select in node.find_all(exp.Select))


def validate_select_query(query: str) -> None:
    """
    Verifies that the query is a single valid SELECT query. The SELECTs can be
    combined with the table operators. Declines any other types of statements
    including the SELECT INTO. Raises a ValueError if the query is not accepted.
    """
    try:
        statements = _parse_statements(_remove_emits_clauses(query))
    except (ParseError, TokenError) as e:
        raise ValueError(UNPARSABLE_QUERY_MESSAGE) from e
    if len(statements) > 1:
        raise ValueError(MULTIPLE_STATEMENTS_MESSAGE)
    if (
        not statements
        or not _is_select_query(statements[0])
        or _has_data_modification(statements[0])
    ):
        raise ValueError(NOT_SELECT_QUERY_MESSAGE)


def remove_info_column(result: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """
    Removes the column with extra information, collected for data filtering.
    """
    for row in result:
        if INFO_COLUMN in row:
            row.pop(INFO_COLUMN)
    return result


def _statement_to_tabular(statement: ExaStatement) -> QueryResult:
    """
    Reads a query result positionally instead of as dict rows, so that columns are
    read from the cursor metadata (correct even for an empty result set) rather than
    from the keys of the first row.
    """
    statement.fetch_dict = False
    return QueryResult(
        columns=statement.column_names(),
        rows=[list(row) for row in statement],
    )


_NUMERIC_TYPE_PREFIXES = frozenset(
    [
        "DECIMAL",
        "NUMERIC",
        "DOUBLE",
        "DOUBLE PRECISION",
        "FLOAT",
        "REAL",
        "INTEGER",
        "INT",
        "BIGINT",
        "SMALLINT",
        "SHORTINT",
        "BYTEINT",
        "TINYINT",
        "NUMBER",
    ]
)


def _is_numeric_type(sql_type: str) -> bool:
    return sql_type.split("(")[0].strip().upper() in _NUMERIC_TYPE_PREFIXES


def _build_stats_query(table_ref: exp.Table, columns: list[DBColumn]) -> str:
    """
    Builds a single-row SELECT that computes:
    - ROW_COUNT: total row count
    - DISTINCT_i: COUNT(DISTINCT col) for every column
    - MIN_i / MAX_i: min and max for numeric columns
    - NULL_COUNT_i: COUNT(*) - COUNT(col) — number of NULLs per column
    Positional aliases avoid collisions with arbitrary column names. A column can
    still be named like one of the aliases, e.g. "ROW_COUNT". The columns are
    qualified with the table alias, otherwise SQLGlot would make such a column a
    reference to the alias (LOCAL.ROW_COUNT).
    """
    select_exprs: list[exp.Expression] = [
        exp.alias_(exp.Count(this=exp.Star()), "ROW_COUNT"),
    ]
    for i, col in enumerate(columns):
        col_ref = exp.column(col.name, table="T", quoted=True)
        select_exprs.append(
            exp.alias_(
                exp.Count(this=exp.Distinct(expressions=[col_ref])),
                f"DISTINCT_{i}",
            )
        )
        if _is_numeric_type(col.type):
            select_exprs.append(exp.alias_(exp.Min(this=col_ref), f"MIN_{i}"))
            select_exprs.append(exp.alias_(exp.Max(this=col_ref), f"MAX_{i}"))
        null_col_ref = exp.column(col.name, table="T", quoted=True)
        select_exprs.append(
            exp.alias_(
                exp.Sub(
                    this=exp.Count(this=exp.Star()),
                    expression=exp.Count(this=null_col_ref),
                ),
                f"NULL_COUNT_{i}",
            )
        )
    return (
        exp.Select()
        .from_(exp.alias_(table_ref, "T", quoted=True, table=True))
        .select(*select_exprs)
        .sql(dialect="exasol")
    )


def _build_top_values_query(table_ref: exp.Table, col: DBColumn, top_n: int) -> str:
    """
    Builds a query that returns the top_n most frequent non-NULL values of a column,
    ordered by descending frequency.
    """

    def col_ref() -> exp.Column:
        return exp.Column(this=exp.Identifier(this=col.name, quoted=True))

    return (
        exp.Select()
        .from_(table_ref)
        .select(col_ref())
        .where(exp.Not(this=exp.Is(this=col_ref(), expression=exp.Null())))
        .group_by(col_ref())
        .order_by(exp.Ordered(this=exp.Count(this=exp.Star()), desc=True))
        .limit(top_n)
        .sql(dialect="exasol")
    )


def _build_sample_query(table_ref: exp.Table, sample_size: int) -> str:
    return (
        exp.Select()
        .from_(table_ref)
        .select(exp.Star())
        .limit(sample_size)
        .sql(dialect="exasol")
    )


def _build_column_summaries(
    columns: list[DBColumn],
    stats_row: dict[str, Any] | None,
    column_top_values: list[list[Any]],
) -> list[DBColumnSummary]:
    summaries = []
    row_count = int(stats_row.get("ROW_COUNT", 0) or 0) if stats_row else 0
    for i, col in enumerate(columns):
        is_numeric = _is_numeric_type(col.type)
        raw_min = stats_row.get(f"MIN_{i}") if is_numeric and stats_row else None
        raw_max = stats_row.get(f"MAX_{i}") if is_numeric and stats_row else None
        null_count = int(stats_row.get(f"NULL_COUNT_{i}", 0) or 0) if stats_row else 0
        summaries.append(
            DBColumnSummary(
                name=col.name,
                type=col.type,
                comment=col.comment,
                distinct_count=stats_row.get(f"DISTINCT_{i}", 0) if stats_row else 0,
                min=str(raw_min) if raw_min is not None else None,
                max=str(raw_max) if raw_max is not None else None,
                top_values=column_top_values[i],
                has_nulls=null_count > 0,
                null_percentage=(
                    round(null_count / row_count * 100) if row_count > 0 else 0
                ),
            )
        )
    return summaries


def _strip_trailing_semicolons(query: str) -> str:
    """
    Removes the trailing semicolons from the query, together with everything after
    the last statement token, e.g. a trailing comment. Uses the tokenizer, so that
    a semicolon in a string literal, quoted identifier or comment is left alone.
    """
    try:
        tokens = ExtendedExasolDialect().tokenize(query)
    except TokenError as e:
        raise ValueError(UNPARSABLE_QUERY_MESSAGE) from e
    while tokens and tokens[-1].token_type == TokenType.SEMICOLON:
        tokens.pop()
    if not tokens:
        # Defensive: the query is normally validated before it gets here.
        raise ValueError(NOT_SELECT_QUERY_MESSAGE)
    return query[: tokens[-1].end + 1]


def _build_preview_query(query: str, row_limit: int) -> str:
    """
    Wraps the query in a SELECT with the row limit. The query is inserted as is,
    without being parsed and regenerated by SQLGlot. SQLGlot doesn't understand
    some Exasol syntax, e.g. the EMITS clause, and a regenerated query may differ
    from the original one, e.g. in the names of the result columns.
    """
    query = _strip_trailing_semicolons(query)
    # An exp.Var is rendered verbatim. The line breaks are a safeguard against a
    # line comment at the end of the query commenting out the rest of the wrapper.
    inner_query = exp.Var(this=f"\n{query}\n")
    return (
        exp.select(exp.Star())
        .from_(exp.Subquery(this=inner_query))
        .limit(row_limit)
        .sql(dialect=ExtendedExasolDialect)
    )


_PROFILE_TABLE = exp.Table(
    this=exp.Identifier(this="EXA_USER_PROFILE_LAST_DAY"),
    db=exp.Identifier(this="EXA_STATISTICS"),
)

_PROFILE_COLUMNS = (
    "PART_NAME",
    "PART_INFO",
    "OBJECT_SCHEMA",
    "OBJECT_NAME",
    "OBJECT_ROWS",
    "DURATION",
    "CPU",
)


def _build_profile_select(_query: str) -> str:
    """
    Builds a SELECT against EXA_STATISTICS.EXA_USER_PROFILE_LAST_DAY that returns
    the execution plan rows for the most recent DQL statement in the current session.
    """
    # These are SQL functions called without parentheses, not columns. As columns,
    # SQLGlot would quote them, since they are reserved words.
    current_session = exp.var("CURRENT_SESSION")
    current_statement = exp.var("CURRENT_STATEMENT")
    subquery = (
        exp.Select()
        .from_(_PROFILE_TABLE)
        .select(exp.Max(this=exp.column("STMT_ID")))
        .where(
            exp.column("SESSION_ID").eq(current_session),
            exp.LT(this=exp.column("STMT_ID"), expression=current_statement),
            exp.column("COMMAND_CLASS").eq(exp.Literal.string("DQL")),
        )
    )
    return (
        exp.Select()
        .from_(_PROFILE_TABLE)
        .select(*_PROFILE_COLUMNS)
        .where(
            exp.column("SESSION_ID").eq(current_session),
            exp.column("STMT_ID").eq(subquery.subquery()),
        )
        .order_by(exp.column("PART_ID"))
        .sql(dialect="exasol")
    )


_SYS = exp.Identifier(this="SYS")


def _build_list_preprocessors_query() -> str:
    return (
        exp.select(
            exp.column("SCRIPT_SCHEMA").as_(SCHEMA_FIELD),
            exp.column("SCRIPT_NAME").as_(NAME_FIELD),
            exp.column("SCRIPT_COMMENT").as_(COMMENT_FIELD),
        )
        .from_(exp.Table(this=exp.Identifier(this="EXA_ALL_SCRIPTS"), db=_SYS))
        .where(exp.column("SCRIPT_TYPE").eq("PREPROCESSOR"))
        .order_by("SCRIPT_SCHEMA", "SCRIPT_NAME")
        .sql(dialect="exasol", identify=True)
    )


_PROFILE_ON = "ALTER SESSION SET PROFILE = 'ON'"
_PROFILE_OFF = "ALTER SESSION SET PROFILE = 'OFF'"


def _build_current_preprocessor_query() -> str:
    return (
        exp.select(exp.column("SESSION_VALUE"))
        .from_(exp.Table(this=exp.Identifier(this="EXA_PARAMETERS"), db=_SYS))
        .where(exp.column("PARAMETER_NAME").eq("SQL_PREPROCESSOR_SCRIPT"))
        .sql(dialect="exasol", identify=True)
    )


def _build_set_preprocessor_query(schema_name: str, script_name: str) -> str:
    # Currently, the ALTER SESSION query is not supported by SQLGlot.
    schema_id, script_id = (
        exp.Identifier(this=name, quoted=True).sql(dialect="exasol")
        for name in (schema_name, script_name)
    )
    return f"ALTER SESSION SET SQL_PREPROCESSOR_SCRIPT = {schema_id}.{script_id}"


def _db_table_name(schema_name: str, table_name: str) -> str:
    """
    Returns the name of the table as stored in the database. A name is normally
    used exactly as given. The exception are the system tables: their names are all
    upper case and can't have case variants, so they are matched ignoring the case.
    The schema name itself is matched exactly, since a user schema can be named
    e.g. "sys".
    """
    return table_name.upper() if is_system_schema(schema_name) else table_name


class ExasolMCPServer(FastMCP):
    """
    An Exasol MCP server based on FastMCP.

    Args:
        connection:
            pyexasol connection wrapper.
        config:
            The server configuration.
        bucketfs_location:
            Optional BucketFS PathLike object. If not provided or None
            the BucketFS tools should not be registered.
        kwargs:
            Extra arguments to be passed to FastMCP.
    """

    def __init__(
        self,
        connection: DbConnection,
        config: McpServerSettings,
        bucketfs_location: bfs.path.PathLike | None = None,
        **kwargs,
    ) -> None:
        super().__init__(name="exasol-mcp", version=__version__, **kwargs)
        self.connection = connection
        self.bucketfs_tools = (
            BucketFsTools(bucketfs_location, config)
            if bucketfs_location is not None
            else None
        )
        self.meta_query = ExasolMetaQuery(config)

    @property
    def config(self) -> McpServerSettings:
        return self.meta_query.config

    def _execute_meta_query(
        self, query: str, model_cls: type[M], keywords: list[str] | None = None
    ) -> list[M]:
        """
        Executes a metadata query and returns the result as a list of instances
        of the specified class.
        Applies the keyword fitter if provided.
        Removes the column with extra information that could be added to the result
        to assist filtering. This is necessary to avoid polluting the LLM's context
        with data it doesn't need at the current stage.
        """
        result = self.connection.execute_query(query, fetch=fetchall)
        if keywords:
            result = keyword_filter(result, keywords, language=self.config.language)
            result = remove_info_column(result)
        return [model_cls.model_validate(row) for row in result]

    def _index_by_name(
        self, objects: list[QualifiedDBObject]
    ) -> dict[str, QualifiedDBObject]:
        """
        Builds a dict from the exact object name to the object itself.
        """
        return {obj.name: obj for obj in objects}

    def _group_rows_by_table(
        self, rows: list[dict[str, Any]], table_column: str, model_cls: type[M]
    ) -> dict[str, list[M]]:
        """
        Groups raw metadata rows by the exact value of `table_column`,
        validating each row into `model_cls`. `table_column` itself is not part
        of the model and is dropped before validation.
        """
        result: dict[str, list[M]] = {}
        for row in rows:
            table_name = row.pop(table_column)
            result.setdefault(table_name, []).append(model_cls.model_validate(row))
        return result

    def list_schemas(self) -> list[DBObject]:
        if not self.config.schemas.enable:
            raise RuntimeError("The schema listing is disabled.")

        query = self.meta_query.get_metadata(MetaType.SCHEMA)
        return self._execute_meta_query(query, DBObject)

    def find_schemas(self, keywords: KeywordsArg) -> list[DBObject]:
        if not self.config.schemas.enable:
            raise RuntimeError("The schema listing is disabled.")

        query = self.meta_query.find_schemas()
        return self._execute_meta_query(query, DBObject, keywords)

    def list_tables(self, schema_name: SchemaNameArg) -> list[QualifiedDBObject]:
        table_conf = self.config.tables
        view_conf = self.config.views
        if (not table_conf.enable) and (not view_conf.enable):
            raise RuntimeError("Both the table and the view listings are disabled.")

        query = "\nUNION\n".join(
            self.meta_query.get_metadata(meta_type, schema_name)
            for meta_type, conf in zip(
                [MetaType.TABLE, MetaType.VIEW], [table_conf, view_conf]
            )
            if conf.enable
        )
        return self._execute_meta_query(query, QualifiedDBObject)

    def find_tables(
        self, keywords: KeywordsArg, schema_name: OptionalSchemaNameArg
    ) -> list[QualifiedDBObject]:
        if (not self.config.tables.enable) and (not self.config.views.enable):
            raise RuntimeError("Both the table and the view listings are disabled.")

        query = self.meta_query.find_tables(schema_name)
        return self._execute_meta_query(query, QualifiedDBObject, keywords)

    def list_functions(self, schema_name: SchemaNameArg) -> list[QualifiedDBObject]:
        if not self.config.functions.enable:
            raise RuntimeError("The function listing is disabled.")

        query = self.meta_query.get_metadata(MetaType.FUNCTION, schema_name)
        return self._execute_meta_query(query, QualifiedDBObject)

    def find_functions(
        self, keywords: KeywordsArg, schema_name: OptionalSchemaNameArg
    ) -> list[QualifiedDBObject]:
        if not self.config.functions.enable:
            raise RuntimeError("The function listing is disabled.")

        query = self.meta_query.get_metadata(MetaType.FUNCTION, schema_name)
        return self._execute_meta_query(query, QualifiedDBObject, keywords)

    def list_scripts(self, schema_name: SchemaNameArg) -> list[QualifiedDBObject]:
        if not self.config.scripts.enable:
            raise RuntimeError("The script listing is disabled.")

        query = self.meta_query.get_metadata(MetaType.SCRIPT, schema_name)
        return self._execute_meta_query(query, QualifiedDBObject)

    def find_scripts(
        self, keywords: KeywordsArg, schema_name: OptionalSchemaNameArg
    ) -> list[QualifiedDBObject]:
        if not self.config.scripts.enable:
            raise RuntimeError("The script listing is disabled.")

        query = self.meta_query.get_metadata(MetaType.SCRIPT, schema_name)
        return self._execute_meta_query(query, QualifiedDBObject, keywords)

    def _fetch_columns(
        self, schema_name: str, table_names: list[str]
    ) -> dict[str, list[DBColumn]]:
        """
        Fetches columns for one or more tables in a single query, grouped by
        the exact table name. A table with no rows in the result is simply
        absent from the returned dict.
        """
        if not self.config.columns.enable:
            raise RuntimeError("The column listing is disabled.")
        query = self.meta_query.describe_columns(schema_name, table_names)
        return self._group_rows_by_table(
            self.connection.execute_query(query, fetch=fetchall),
            "COLUMN_TABLE",
            DBColumn,
        )

    def _fetch_constraints(
        self, schema_name: str, table_names: list[str]
    ) -> dict[str, list[DBConstraint]]:
        """
        Fetches constraints for one or more tables in a single query, grouped by
        the exact table name. A table with no rows in the result is simply
        absent from the returned dict.
        """
        if not self.config.columns.enable:
            raise RuntimeError("The constraint listing is disabled.")
        query = self.meta_query.describe_constraints(schema_name, table_names)
        return self._group_rows_by_table(
            self.connection.execute_query(query, fetch=fetchall),
            "CONSTRAINT_TABLE",
            DBConstraint,
        )

    def describe_tables(
        self, schema_name: ExactSchemaNameArg, table_names: TableNamesArg
    ) -> list[DBTable]:
        """
        Describes one or more tables or views in the given schema. Pass every
        table or view you need in a single call instead of calling this tool
        once per name.
        """
        if not table_names:
            return []
        if not self.config.columns.enable:
            raise RuntimeError("The column listing is disabled.")

        requested_names = table_names
        table_names = [
            _db_table_name(schema_name, table_name) for table_name in requested_names
        ]
        system_table = is_system_schema(schema_name)
        if system_table:
            meta_query = self.meta_query.get_system_tables(schema_name, table_names)
        else:
            meta_query = self.meta_query.describe_table(schema_name, table_names)
        meta_by_name = self._index_by_name(
            self._execute_meta_query(meta_query, QualifiedDBObject)
        )
        columns_by_name = self._fetch_columns(schema_name, table_names)
        constraints_by_name = (
            {} if system_table else self._fetch_constraints(schema_name, table_names)
        )

        results: list[DBTable] = []
        errors: list[str] = []
        for requested_name, table_name in zip(requested_names, table_names):
            meta = meta_by_name.get(table_name)
            if meta is None:
                errors.append(
                    f"The table or view {schema_name}.{requested_name} not found."
                )
                continue
            # A table or view in Exasol always has at least one column, so an
            # empty result here indicates something went wrong, not that the
            # table or view legitimately has no columns.
            columns = columns_by_name.get(table_name)
            if not columns:
                errors.append(
                    f"Failed to retrieve columns for the table or view "
                    f"{schema_name}.{requested_name}."
                )
                continue
            results.append(
                DBTable(
                    **meta.model_dump(),
                    columns=columns,
                    constraints=(
                        None
                        if system_table
                        else constraints_by_name.get(table_name, [])
                    ),
                )
            )
        if errors:
            raise ValueError("; ".join(errors))
        return results

    def _get_table_comment(self, schema_name: str, table_name: str) -> str | None:
        db_table_name = _db_table_name(schema_name, table_name)
        if is_system_schema(schema_name):
            query = self.meta_query.get_system_tables(schema_name, [db_table_name])
        else:
            query = self.meta_query.describe_table(schema_name, [db_table_name])
        table_meta = self._execute_meta_query(query, QualifiedDBObject)
        if not table_meta:
            raise ValueError(f"The table or view {schema_name}.{table_name} not found.")
        return table_meta[0].comment

    def _fetch_column_top_values(
        self, table_ref: exp.Table, columns: list[DBColumn], top_n: int
    ) -> list[list[Any]]:
        result = []
        for col in columns:
            result.append(
                self.connection.execute_query(
                    _build_top_values_query(table_ref, col, top_n),
                    snapshot=False,
                    fetch=fetchcol,
                )
            )
        return result

    def _summarize_table_core(
        self, schema_name: str, table_name: str, sample_size: int, top_values: int
    ) -> tuple[str | None, int, list[DBColumnSummary], list[dict[str, Any]]]:
        if not self.config.enable_summarize_table:
            raise RuntimeError("The table summarization is disabled.")
        db_table_name = _db_table_name(schema_name, table_name)
        columns = self._fetch_columns(schema_name, [db_table_name]).get(
            db_table_name, []
        )
        comment = self._get_table_comment(schema_name, table_name)
        table_ref = exp.Table(
            this=exp.Identifier(this=db_table_name, quoted=True),
            db=exp.Identifier(this=schema_name, quoted=True),
        )
        stats_row = self.connection.execute_query(
            _build_stats_query(table_ref, columns),
            snapshot=False,
            fetch=fetchone,
        )
        column_top_values = self._fetch_column_top_values(
            table_ref, columns, top_values
        )
        sample_data = self.connection.execute_query(
            _build_sample_query(table_ref, sample_size),
            snapshot=False,
            fetch=fetchall,
        )
        column_summaries = _build_column_summaries(
            columns, stats_row, column_top_values
        )
        row_count = stats_row.get("ROW_COUNT", 0) if stats_row else 0
        return comment, row_count, column_summaries, sample_data

    def summarize_table(
        self,
        schema_name: ExactSchemaNameArg,
        table_name: TableNameArg,
        sample_size: SampleSizeArg = 10,
        top_values: TopValuesArg = 5,
    ) -> DBTableSummary:
        comment, row_count, column_summaries, sample_data = self._summarize_table_core(
            schema_name, table_name, sample_size, top_values
        )
        return DBTableSummary(
            schema=schema_name,
            name=_db_table_name(schema_name, table_name),
            comment=comment,
            row_count=row_count,
            columns=column_summaries,
            sample=sample_data,
        )

    def summarize_table_tabular(
        self,
        schema_name: ExactSchemaNameArg,
        table_name: TableNameArg,
        sample_size: SampleSizeArg = 10,
        top_values: TopValuesArg = 5,
    ) -> DBTableSummaryTabular:
        comment, row_count, column_summaries, sample_data = self._summarize_table_core(
            schema_name, table_name, sample_size, top_values
        )
        sample_columns = [c.name for c in column_summaries]
        return DBTableSummaryTabular(
            schema=schema_name,
            name=_db_table_name(schema_name, table_name),
            comment=comment,
            row_count=row_count,
            columns=column_summaries,
            sample=QueryResult(
                columns=sample_columns,
                rows=[[row[c] for c in sample_columns] for row in sample_data],
            ),
        )

    def describe_functions(
        self, schema_name: ExactSchemaNameArg, func_names: FunctionNamesArg
    ) -> list[DBReturnFunction]:
        """
        Describes one or more custom functions in the given schema. Pass every
        function you need in a single call instead of calling this tool once
        per name.
        """
        parser = FuncParameterParser(connection=self.connection, settings=self.config)
        return cast(
            list[DBReturnFunction], parser.describe_many(schema_name, func_names)
        )

    def describe_scripts(
        self, schema_name: ExactSchemaNameArg, func_names: FunctionNamesArg
    ) -> list[DBReturnFunction | DBEmitFunction]:
        """
        Describes one or more User Defined Functions (UDFs) in the given schema.
        Pass every UDF you need in a single call instead of calling this tool
        once per name.
        """
        parser = ScriptParameterParser(connection=self.connection, settings=self.config)
        return cast(
            list[DBReturnFunction | DBEmitFunction],
            parser.describe_many(schema_name, func_names),
        )

    def _execute_select_query(
        self, query: str, row_limit: int | None, fetch: Callable[[ExaStatement], T]
    ) -> T:
        if not self.config.enable_read_query:
            raise RuntimeError("Query execution is disabled.")
        validate_select_query(query)
        effective_row_limit = (
            row_limit if row_limit is not None else self.config.default_row_limit
        )
        effective_query = (
            _build_preview_query(query, effective_row_limit)
            if effective_row_limit is not None
            else query
        )
        return self.connection.execute_query(
            effective_query, snapshot=False, fetch=fetch
        )

    def execute_query(
        self, query: QueryArg, row_limit: RowLimitArg = None
    ) -> list[dict[str, Any]]:
        return self._execute_select_query(query, row_limit, fetchall)

    def execute_query_tabular(
        self, query: QueryArg, row_limit: RowLimitArg = None
    ) -> QueryResult:
        return self._execute_select_query(query, row_limit, _statement_to_tabular)

    def _run_profile_query(self, query: str, fetch: Callable[[ExaStatement], T]) -> T:
        if not self.config.enable_query_profiling:
            raise RuntimeError("Query profiling is disabled.")
        validate_select_query(query)
        # Profiling is always turned off at the end, also if it was on before:
        # a pooled session must not be left with profiling on. If a statement
        # fails, e.g. the query itself, the `OFF` in the batch is not executed, so
        # it's also passed as a cleanup query.
        statements = [
            _PROFILE_ON,
            query,
            "FLUSH STATISTICS",
            _PROFILE_OFF,
            _build_profile_select(query),
        ]
        return self.connection.execute_query(
            statements,
            snapshot=False,
            fetch=fetch,
            cleanup_queries=[_PROFILE_OFF],
        )

    def profile_query(self, query: QueryArg) -> list[dict[str, Any]]:
        return self._run_profile_query(query, fetchall)

    def profile_query_tabular(self, query: QueryArg) -> QueryResult:
        return self._run_profile_query(query, _statement_to_tabular)

    async def execute_write_query(
        self, query: QueryArg, ctx: Context
    ) -> str | None | InputRequiredResult:
        if not self.config.enable_write_query:
            raise RuntimeError(
                "The execution of Data Definition and "
                "Data Manipulation queries is disabled."
            )

        if self.config.disable_elicitation:
            self.connection.execute_query(query, snapshot=False)
            return None

        response_type = create_query_elicitation_type(query)
        if is_input_required_era(ctx):
            user_input = read_input(ctx, response_type)
            if user_input is None:
                return request_input(WRITE_QUERY_MESSAGE, response_type)
            raise_if_not_accepted(user_input.action, "The query execution")
            return self._execute_accepted_write_query(user_input.data.sql, query)

        confirmation = await ctx.elicit(
            message=WRITE_QUERY_MESSAGE,
            response_type=response_type,
        )
        raise_if_not_accepted(confirmation.action, "The query execution")
        return self._execute_accepted_write_query(confirmation.data.sql, query)

    def _execute_accepted_write_query(
        self, accepted_query: str, query: str
    ) -> str | None:
        """
        Executes the write query accepted in elicitation. Returns the accepted query
        if it differs from the original one, otherwise None.
        """
        self.connection.execute_query(accepted_query, snapshot=False)
        if accepted_query != query:
            return accepted_query
        return None

    def list_sql_types(self) -> list[SQLTypeInfo]:
        query = ExasolMetaQuery.get_sql_types()
        return self._execute_meta_query(query, SQLTypeInfo)

    def _list_system_tables(self, info_type: SysInfoType) -> list[str]:
        query = self.meta_query.get_system_tables(info_type.value)
        result = self._execute_meta_query(query, QualifiedDBObject)
        # To save the token space, we only return the names
        return [obj.name for obj in result]

    def list_system_tables(self) -> list[str]:
        return self._list_system_tables(SysInfoType.SYSTEM)

    def list_statistics_tables(self) -> list[str]:
        return self._list_system_tables(SysInfoType.STATISTICS)

    def describe_system_table(self, table_name: SystemTableNameArg) -> DBTable:
        return self.describe_tables(SysInfoType.SYSTEM.value, [table_name])[0]

    def describe_statistics_table(self, table_name: SystemTableNameArg) -> DBTable:
        return self.describe_tables(SysInfoType.STATISTICS.value, [table_name])[0]

    def list_keywords(
        self,
        reserved: Annotated[
            bool,
            Field(
                description=(
                    "If set to True, the tool selects reserved keywords, "
                    "otherwise non-reserved keywords."
                )
            ),
        ],
        letter: Annotated[
            str, Field(description="selects keywords starting from this letter")
        ],
    ) -> list[str]:
        query = ExasolMetaQuery.get_keywords(reserved, letter)
        return self.connection.execute_query(query, fetch=fetchcol)

    def list_preprocessors(self) -> DBPreprocessorList:
        preprocessors = self._execute_meta_query(
            _build_list_preprocessors_query(), QualifiedDBObject
        )
        current = self.connection.execute_query(
            _build_current_preprocessor_query(),
            fetch=fetchval,
        )
        return DBPreprocessorList(
            preprocessors=preprocessors, current_preprocessor=current
        )

    def set_preprocessor(
        self,
        schema_name: ExactSchemaNameArg,
        script_name: PreprocessorScriptNameArg,
    ) -> str:
        self.connection.execute_query(
            _build_set_preprocessor_query(schema_name, script_name),
            snapshot=False,
        )
        return f"{schema_name}.{script_name}"

    def health_check(self) -> JSONResponse:
        """
        A simple health check, runs a trivial query to verify that the DB is accessible.
        """
        try:
            result = self.connection.execute_query(
                "SELECT 1", no_auth=True, fetch=fetchval
            )
            if result == 1:
                return JSONResponse(
                    {"status": "healthy", "service": "exasol-mcp-server"}
                )
        except Exception:  # pylint: disable=broad-except
            pass  # nosec
        return JSONResponse({"status": "unhealthy", "service": "exasol-mcp-server"})
