import asyncio
import json
import logging
import os
import re
from contextlib import suppress
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any

import click
import exasol.bucketfs as bfs
from exasol.telemetry import client as telemetry
from fastmcp import FastMCP
from fastmcp.client import Client
from fastmcp.server.providers.skills import SkillsDirectoryProvider
from fastmcp.utilities.skills import sync_skills
from mcp.types import ToolAnnotations
from pydantic import ValidationError

import exasol.ai.mcp.server.connection.connection_factory as cf
from exasol.ai.mcp.server.connection.db_connection import DbConnection
from exasol.ai.mcp.server.setup.generic_auth import (
    get_auth_kwargs,
    str_to_bool,
)
from exasol.ai.mcp.server.setup.server_settings import (
    McpServerSettings,
)
from exasol.ai.mcp.server.tools.dialect_tools import (
    builtin_function_categories,
    describe_builtin_function,
    list_builtin_functions,
)
from exasol.ai.mcp.server.tools.mcp_server import ExasolMCPServer
from exasol.ai.mcp.server.version import __version__

_SKILLS_DIR = Path(__file__).parent / "skills"

ENV_SETTINGS = "EXA_MCP_SETTINGS"
""" MCP server settings json or a name of a json file with the settings """

ENV_LOG_FILE = "EXA_MCP_LOG_FILE"
ENV_LOG_LEVEL = "EXA_MCP_LOG_LEVEL"
ENV_LOG_MAX_SIZE = "EXA_MCP_LOG_MAX_SIZE"
ENV_LOG_BACKUP_COUNT = "EXA_MCP_LOG_BACKUP_COUNT"
ENV_LOG_FORMATTER = "EXA_MCP_LOG_FORMATTER"
ENV_LOG_TO_CONSOLE = "EXA_MCP_LOG_TO_CONSOLE"
ENV_LOG_IGNORE = "EXA_MCP_LOG_IGNORE"

DEFAULT_LOG_LEVEL = logging.WARNING
DEFAULT_LOG_MAX_SIZE = 1048576  # 1 MB
DEFAULT_LOG_BACKUP_COUNT = 5


def _register_list_schemas(mcp_server: ExasolMCPServer) -> None:
    mcp_server.tool(
        mcp_server.list_schemas,
        name="list_exasol_schemas",
        annotations=ToolAnnotations(read_only_hint=True),
    )


def _register_find_schemas(mcp_server: ExasolMCPServer) -> None:
    mcp_server.tool(
        mcp_server.find_schemas,
        name="find_exasol_schemas",
        annotations=ToolAnnotations(read_only_hint=True),
    )


def _register_list_tables(mcp_server: ExasolMCPServer) -> None:
    mcp_server.tool(
        mcp_server.list_tables,
        name="list_exasol_tables_and_views",
        annotations=ToolAnnotations(read_only_hint=True),
    )


def _register_find_tables(mcp_server: ExasolMCPServer) -> None:
    mcp_server.tool(
        mcp_server.find_tables,
        name="find_exasol_tables_and_views",
        annotations=ToolAnnotations(read_only_hint=True),
    )


def _register_list_functions(mcp_server: ExasolMCPServer) -> None:
    mcp_server.tool(
        mcp_server.list_functions,
        name="list_exasol_custom_functions",
        annotations=ToolAnnotations(read_only_hint=True),
    )


def _register_find_functions(mcp_server: ExasolMCPServer) -> None:
    mcp_server.tool(
        mcp_server.find_functions,
        name="find_exasol_custom_functions",
        annotations=ToolAnnotations(read_only_hint=True),
    )


def _register_list_scripts(mcp_server: ExasolMCPServer) -> None:
    mcp_server.tool(
        mcp_server.list_scripts,
        name="list_exasol_user_defined_functions",
        annotations=ToolAnnotations(read_only_hint=True),
    )


def _register_find_scripts(mcp_server: ExasolMCPServer) -> None:
    mcp_server.tool(
        mcp_server.find_scripts,
        name="find_exasol_user_defined_functions",
        annotations=ToolAnnotations(read_only_hint=True),
    )


def _register_describe_tables(mcp_server: ExasolMCPServer) -> None:
    mcp_server.tool(
        mcp_server.describe_tables,
        name="describe_exasol_tables_and_views",
        annotations=ToolAnnotations(read_only_hint=True),
    )


def _register_summarize_table(mcp_server: ExasolMCPServer) -> None:
    fn = (
        mcp_server.summarize_table_tabular
        if mcp_server.config.query_result_format == "tabular"
        else mcp_server.summarize_table
    )
    mcp_server.tool(
        fn,
        name="summarize_exasol_table",
        description="Column statistics (distinct count, numeric min/max) and a row sample.",
        annotations=ToolAnnotations(read_only_hint=True),
    )


def _register_describe_functions(mcp_server: ExasolMCPServer) -> None:
    mcp_server.tool(
        mcp_server.describe_functions,
        name="describe_exasol_custom_functions",
        annotations=ToolAnnotations(read_only_hint=True),
    )


def _register_describe_scripts(mcp_server: ExasolMCPServer) -> None:
    mcp_server.tool(
        mcp_server.describe_scripts,
        name="describe_exasol_user_defined_functions",
        annotations=ToolAnnotations(read_only_hint=True),
    )


def _register_execute_query(mcp_server: ExasolMCPServer) -> None:
    fn = (
        mcp_server.execute_query_tabular
        if mcp_server.config.query_result_format == "tabular"
        else mcp_server.execute_query
    )
    mcp_server.tool(
        fn,
        name="execute_exasol_query",
        description=(
            "The query must be a SELECT statement, or SELECT statements combined "
            "with UNION [ALL], INTERSECT, MINUS or EXCEPT. Returns data selected by "
            "the query."
        ),
        annotations=ToolAnnotations(read_only_hint=True),
    )


def _register_profile_query(mcp_server: ExasolMCPServer) -> None:
    fn = (
        mcp_server.profile_query_tabular
        if mcp_server.config.query_result_format == "tabular"
        else mcp_server.profile_query
    )
    mcp_server.tool(
        fn,
        name="profile_exasol_query",
        description=(
            "Runs the query with profiling enabled and returns a breakdown of the "
            "execution plan. Use this to understand why a query is slow. The query "
            "must be a SELECT statement, or SELECT statements combined with "
            "UNION [ALL], INTERSECT, MINUS or EXCEPT."
        ),
        annotations=ToolAnnotations(read_only_hint=True),
    )


def _register_execute_write_query(mcp_server: ExasolMCPServer) -> None:
    mcp_server.tool(
        mcp_server.execute_write_query,
        name="execute_exasol_write_query",
        description=(
            "Executes DML or DDL query. Returns modified query "
            "in case it was altered by the user, otherwise none."
        ),
        annotations=ToolAnnotations(destructive_hint=True),
    )


def _register_list_directories(mcp_server: ExasolMCPServer) -> None:
    if mcp_server.bucketfs_tools is not None:
        mcp_server.tool(
            mcp_server.bucketfs_tools.list_directories,
            name="list_bucketfs_directories",
            description=(
                "Returns subdirectories of a specified directory. "
                "The returned paths are relative to the base directory."
            ),
            annotations=ToolAnnotations(read_only_hint=True),
        )


def _register_list_files(mcp_server: ExasolMCPServer) -> None:
    if mcp_server.bucketfs_tools is not None:
        mcp_server.tool(
            mcp_server.bucketfs_tools.list_files,
            name="list_bucketfs_files",
            description=(
                "Returns files in a specified directory. "
                "The returned paths are relative to the base directory."
            ),
            annotations=ToolAnnotations(read_only_hint=True),
        )


def _register_find_files(mcp_server: ExasolMCPServer) -> None:
    if mcp_server.bucketfs_tools is not None:
        mcp_server.tool(
            mcp_server.bucketfs_tools.find_files,
            name="find_bucketfs_files",
            description=(
                "Performs a keyword search of files in a specified directory "
                "and all descendant subdirectories. The returned paths are "
                "relative to the base directory."
            ),
            annotations=ToolAnnotations(read_only_hint=True),
        )


def _register_read_file(mcp_server: ExasolMCPServer) -> None:
    if mcp_server.bucketfs_tools is not None:
        mcp_server.tool(
            mcp_server.bucketfs_tools.read_file,
            name="read_bucketfs_text_file",
            annotations=ToolAnnotations(read_only_hint=True),
        )


# FastMCP derives an output schema from the residual of a guard return type. For
# `None | InputRequiredResult` the residual is `NoneType`, which, unlike a plain
# `None` annotation, yields a wrapped `{"result": null}` schema. The tools that
# return nothing pass this explicitly, to stay without an output schema.
NO_OUTPUT_SCHEMA = None


def _register_write_text_to_file(mcp_server: ExasolMCPServer) -> None:
    if mcp_server.bucketfs_tools is not None:
        mcp_server.tool(
            mcp_server.bucketfs_tools.write_text_to_file,
            name="write_text_to_bucketfs_file",
            annotations=ToolAnnotations(destructive_hint=True),
            output_schema=NO_OUTPUT_SCHEMA,
        )


def _register_download_file(mcp_server: ExasolMCPServer) -> None:
    if mcp_server.bucketfs_tools is not None:
        mcp_server.tool(
            mcp_server.bucketfs_tools.download_file,
            description=(
                "Downloads a file from a given url and saves it in the BucketFS. "
                "The file will overwrite an existing file."
            ),
            annotations=ToolAnnotations(destructive_hint=True),
            output_schema=NO_OUTPUT_SCHEMA,
        )


def _register_delete_file(mcp_server: ExasolMCPServer) -> None:
    if mcp_server.bucketfs_tools is not None:
        mcp_server.tool(
            mcp_server.bucketfs_tools.delete_file,
            name="delete_bucketfs_file",
            annotations=ToolAnnotations(destructive_hint=True),
            output_schema=NO_OUTPUT_SCHEMA,
        )


def _register_delete_directory(mcp_server: ExasolMCPServer) -> None:
    if mcp_server.bucketfs_tools is not None:
        mcp_server.tool(
            mcp_server.bucketfs_tools.delete_directory,
            name="delete_bucketfs_directory",
            description="Will recursively delete all files and all subdirectories.",
            annotations=ToolAnnotations(destructive_hint=True),
            output_schema=NO_OUTPUT_SCHEMA,
        )


def _register_list_preprocessors(mcp_server: ExasolMCPServer) -> None:
    mcp_server.tool(
        mcp_server.list_preprocessors,
        name="list_exasol_preprocessors",
        annotations=ToolAnnotations(read_only_hint=True),
    )


def _register_set_preprocessor(mcp_server: ExasolMCPServer) -> None:
    mcp_server.tool(
        mcp_server.set_preprocessor,
        name="set_exasol_preprocessor",
        description=(
            "Activates the specified SQL preprocessor script at the session level. "
            "This setting may be silently reset if the server reconnects to the database. "
            "Verify with list_exasol_preprocessors before running queries that depend on it."
        ),
    )


def _register_list_sql_types(mcp_server: ExasolMCPServer) -> None:
    mcp_server.tool(
        mcp_server.list_sql_types,
        name="list_exasol_sql_types",
        annotations=ToolAnnotations(read_only_hint=True, idempotent_hint=True),
    )


def _register_list_system_tables(mcp_server: ExasolMCPServer) -> None:
    mcp_server.tool(
        mcp_server.list_system_tables,
        name="list_exasol_system_tables",
        annotations=ToolAnnotations(read_only_hint=True, idempotent_hint=True),
    )


def _register_describe_system_table(mcp_server: ExasolMCPServer) -> None:
    mcp_server.tool(
        mcp_server.describe_system_table,
        name="describe_exasol_system_table",
        annotations=ToolAnnotations(read_only_hint=True, idempotent_hint=True),
    )


def _register_list_statistics_tables(mcp_server: ExasolMCPServer) -> None:
    mcp_server.tool(
        mcp_server.list_statistics_tables,
        name="list_exasol_statistics_tables",
        annotations=ToolAnnotations(read_only_hint=True, idempotent_hint=True),
    )


def _register_describe_statistics_table(mcp_server: ExasolMCPServer) -> None:
    mcp_server.tool(
        mcp_server.describe_statistics_table,
        name="describe_exasol_statistics_table",
        annotations=ToolAnnotations(read_only_hint=True, idempotent_hint=True),
    )


def _register_list_keywords(mcp_server: ExasolMCPServer) -> None:
    mcp_server.tool(
        mcp_server.list_keywords,
        name="list_exasol_keywords",
        annotations=ToolAnnotations(read_only_hint=True, idempotent_hint=True),
    )


def _register_builtin_function_categories(mcp_server: ExasolMCPServer) -> None:
    mcp_server.tool(
        builtin_function_categories,
        name="list_exasol_built_in_function_categories",
        annotations=ToolAnnotations(read_only_hint=True, idempotent_hint=True),
    )


def _register_list_builtin_functions(mcp_server: ExasolMCPServer) -> None:
    mcp_server.tool(
        list_builtin_functions,
        name="list_exasol_built_in_functions",
        annotations=ToolAnnotations(read_only_hint=True, idempotent_hint=True),
    )


def _register_describe_builtin_function(mcp_server: ExasolMCPServer) -> None:
    mcp_server.tool(
        describe_builtin_function,
        name="describe_exasol_built_in_function",
        annotations=ToolAnnotations(read_only_hint=True, idempotent_hint=True),
    )


def register_tools(mcp_server: ExasolMCPServer, config: McpServerSettings) -> None:
    if config.schemas.enable:
        if config.enable_list_tools:
            _register_list_schemas(mcp_server)
        if config.enable_find_tools:
            _register_find_schemas(mcp_server)
    if config.tables.enable or config.views.enable:
        if config.enable_list_tools:
            _register_list_tables(mcp_server)
        if config.enable_find_tools:
            _register_find_tables(mcp_server)
    if config.functions.enable:
        if config.enable_list_tools:
            _register_list_functions(mcp_server)
        if config.enable_find_tools:
            _register_find_functions(mcp_server)
    if config.scripts.enable:
        if config.enable_list_tools:
            _register_list_scripts(mcp_server)
        if config.enable_find_tools:
            _register_find_scripts(mcp_server)
    if config.enable_preprocessor_tools:
        _register_list_preprocessors(mcp_server)
        _register_set_preprocessor(mcp_server)
    if config.columns.enable:
        _register_describe_tables(mcp_server)
    if config.enable_summarize_table and config.columns.enable:
        _register_summarize_table(mcp_server)
    if config.parameters.enable:
        _register_describe_functions(mcp_server)
        _register_describe_scripts(mcp_server)
    if config.enable_read_query:
        _register_execute_query(mcp_server)
    if config.enable_query_profiling:
        _register_profile_query(mcp_server)
    if config.enable_write_query:
        _register_execute_write_query(mcp_server)
    if config.enable_read_bucketfs:
        _register_list_directories(mcp_server)
        _register_list_files(mcp_server)
        _register_find_files(mcp_server)
        _register_read_file(mcp_server)
    if config.enable_write_bucketfs:
        _register_write_text_to_file(mcp_server)
        _register_download_file(mcp_server)
        _register_delete_file(mcp_server)
        _register_delete_directory(mcp_server)
    if config.enable_dialect_tools:
        _register_list_sql_types(mcp_server)
        _register_list_system_tables(mcp_server)
        _register_list_statistics_tables(mcp_server)
        if config.columns.enable:
            # These tools delegate to describe_tables, which honours the
            # columns setting.
            _register_describe_system_table(mcp_server)
            _register_describe_statistics_table(mcp_server)
        _register_list_keywords(mcp_server)
        _register_builtin_function_categories(mcp_server)
        _register_list_builtin_functions(mcp_server)
        _register_describe_builtin_function(mcp_server)


def register_custom_routes(mcp_server: ExasolMCPServer) -> None:

    @mcp_server.custom_route(path="/health", methods=["GET"])
    def _health_check(request):
        return mcp_server.health_check()


def register_skills(mcp_server: ExasolMCPServer) -> None:
    mcp_server.add_provider(SkillsDirectoryProvider(roots=_SKILLS_DIR))


async def _install_skills_async(target_dir: Path, server_url: str | None) -> list[Path]:
    if server_url:
        async with Client(server_url) as client:
            return await sync_skills(client, target_dir, overwrite=True)
    else:
        server = FastMCP("skills")
        server.add_provider(SkillsDirectoryProvider(roots=_SKILLS_DIR))
        async with Client(server) as client:
            return await sync_skills(client, target_dir, overwrite=True)


def setup_logger(env: dict[str, str]) -> logging.Logger:
    """
    Configures the root logger using the info in the provided configuration dictionary.
    Return the root logger
    """
    logger = logging.getLogger()
    log_level = (
        env[ENV_LOG_LEVEL].strip().upper()
        if ENV_LOG_LEVEL in env
        else DEFAULT_LOG_LEVEL
    )
    try:
        logger.setLevel(log_level)
        invalid_log_level = None
    except ValueError:
        logger.setLevel(DEFAULT_LOG_LEVEL)
        invalid_log_level = log_level

    # Create formatter if provided
    formatter = (
        logging.Formatter(env[ENV_LOG_FORMATTER]) if ENV_LOG_FORMATTER in env else None
    )

    # Add logging to a file, if the file is specified.
    if ENV_LOG_FILE in env:
        # Create logs directory if it doesn't exist
        log_file = env[ENV_LOG_FILE]
        log_dir = os.path.dirname(log_file)
        if log_dir and not os.path.exists(log_dir):
            os.makedirs(log_dir)

        # Create rotating file handler
        max_bytes = (
            int(env[ENV_LOG_MAX_SIZE])
            if ENV_LOG_MAX_SIZE in env
            else DEFAULT_LOG_MAX_SIZE
        )
        backup_count = (
            int(env[ENV_LOG_BACKUP_COUNT])
            if ENV_LOG_BACKUP_COUNT in env
            else DEFAULT_LOG_BACKUP_COUNT
        )
        log_handler = RotatingFileHandler(
            filename=log_file,
            maxBytes=max_bytes,
            backupCount=backup_count,
            encoding="utf-8",
        )

        if formatter is not None:
            log_handler.setFormatter(formatter)
        logger.addHandler(log_handler)

    # Add logging to the console if specified.
    if (ENV_LOG_TO_CONSOLE in env) and str_to_bool(env[ENV_LOG_TO_CONSOLE]):
        console_handler = logging.StreamHandler()
        if formatter is not None:
            console_handler.setFormatter(formatter)
        logger.addHandler(console_handler)

    if ENV_LOG_IGNORE in env:
        for name in env[ENV_LOG_IGNORE].split(","):
            name = name.strip()
            if name:
                logging.getLogger(name).setLevel(logging.CRITICAL + 1)

    # Report an invalid log level after the handlers are in place.
    if invalid_log_level is not None:
        logger.warning(
            "Invalid log level %s in %s, using %s instead.",
            invalid_log_level,
            ENV_LOG_LEVEL,
            logging.getLevelName(DEFAULT_LOG_LEVEL),
        )

    return logger


def get_mcp_settings(env: dict[str, Any]) -> McpServerSettings:
    """
    Reads optional settings. They can be provided either in a json string stored in the
    EXA_MCP_SETTINGS environment variable or in a json file. In the latter case
    EXA_MCP_SETTINGS must contain the file path.
    """
    try:
        settings_text = env.get(ENV_SETTINGS)
        if not settings_text:
            return McpServerSettings()
        elif re.match(r"^\s*\{.*\}\s*$", settings_text, re.DOTALL):
            return McpServerSettings.model_validate_json(settings_text)
        elif os.path.isfile(settings_text):
            with open(settings_text) as f:
                return McpServerSettings.model_validate(json.load(f))
        raise ValueError(
            "Invalid MCP Server configuration settings. The configuration "
            "environment variable should either contain a json string or "
            "point to an existing json file. No json file found at "
            f"{os.path.abspath(settings_text)}."
        )
    except (ValidationError, json.decoder.JSONDecodeError) as config_error:
        raise ValueError("Invalid MCP Server configuration settings.") from config_error


def create_mcp_server(
    connection: DbConnection,
    config: McpServerSettings,
    bucketfs_location: bfs.path.PathLike | None = None,
    **kwargs,
) -> ExasolMCPServer:
    """
    Creates the Exasol MCP Server and registers its tools.
    """
    mcp_server_ = ExasolMCPServer(
        connection=connection,
        config=config,
        bucketfs_location=bucketfs_location,
        **kwargs,
    )
    register_tools(mcp_server_, config)
    register_skills(mcp_server_)
    register_custom_routes(mcp_server_)
    return mcp_server_


def get_env() -> dict[str, Any]:
    return os.environ


# Matches the "error-tags" key in error_code_config.yml.
_PROJECT_SHORT_TAG = "EMCP"
_TELEMETRY_STARTED = "started"


def setup_telemetry():
    # Send the "started" event. The telemetry library sets itself up on the first
    # call, sends the data in a background thread and registers a shutdown hook.
    # A telemetry failure must not prevent the server from starting.
    with suppress(Exception):
        telemetry.track(_PROJECT_SHORT_TAG, __version__, _TELEMETRY_STARTED)


def mcp_server() -> ExasolMCPServer:
    """
    Builds the Exasol MCP server and all its components.
    """
    env = get_env()
    logger = setup_logger(env)
    setup_telemetry()
    mcp_settings = get_mcp_settings(env)
    auth_kwargs = get_auth_kwargs()
    connection_factory = cf.get_connection_factory(env)

    connection = DbConnection(
        connection_factory=connection_factory,
        verbose_errors=mcp_settings.verbose_db_errors,
    )
    # Try to get the BucketFS location only if the bucketfs tools are enabled.
    if mcp_settings.enable_read_bucketfs or mcp_settings.enable_write_bucketfs:
        bucketfs_location = cf.get_bucketfs_location(env)
    else:
        bucketfs_location = None

    server = create_mcp_server(
        connection=connection,
        config=mcp_settings,
        bucketfs_location=bucketfs_location,
        **auth_kwargs,
    )
    logger.info("Exasol MCP Server created.")
    return server


def main():
    """
    Main entry point that creates and runs the MCP server locally.
    """
    server = mcp_server()
    server.run()


@click.command()
@click.option("--transport", default="http", help="MCP Transport (default: http)")
@click.option("--host", default="127.0.0.1", help="Host address (default: 127.0.0.1)")
@click.option(
    "--port",
    default=8000,
    type=click.IntRange(min=1),
    help="Port number (default: 8000)",
)
@click.option(
    "--no-auth", default=False, is_flag=True, help="Allow to run without authentication"
)
def main_http(transport, host, port, no_auth) -> None:
    """
    Runs the MCP server as a Direct HTTP Server.
    """
    server = mcp_server()
    # Verify that an authentication is in place. If not, unless this is explicitly
    # allowed, terminate the process.
    if server.auth is None:
        message = "The server has started without authentication."
        if no_auth:
            logger = logging.getLogger()
            logger.warning(message)
        else:
            raise RuntimeError(message)
    if server.config.verbose_db_errors:
        logging.getLogger().warning(
            "The verbose_db_errors setting is enabled. Database errors returned to "
            "clients include internal details such as the DSN, database user and "
            "session id. Do not use this setting on a server accessible to "
            "untrusted clients."
        )
    server.run(transport=transport, host=host, port=port)


@click.command()
@click.option(
    "--target-dir",
    required=True,
    type=click.Path(),
    help="Directory where skills will be installed.",
)
@click.option(
    "--server-url",
    default=None,
    help="Remote MCP server URL to download skills from. If omitted, bundled skills are installed.",
)
def install_skills_cli(target_dir: str, server_url: str | None) -> None:
    """Install Exasol skills into a local directory for use with MCP clients.

    By default the skills bundled with this package are installed, requiring
    no network access. Pass --server-url to instead download the latest skills
    from a remote Exasol MCP server. Existing skill files are always overwritten,
    so re-running the command updates skills in place.
    """
    paths = asyncio.run(_install_skills_async(Path(target_dir), server_url))
    for path in paths:
        click.echo(f"Installed: {path}")
    if not paths:
        click.echo("No skills installed.")


if __name__ == "__main__":
    main()
