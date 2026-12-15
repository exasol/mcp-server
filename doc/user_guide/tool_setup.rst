Tool Setup
==========

This guide provides detailed information on how to configure Exasol MCP Server tools
to address the requirements of a specific use case.

Enable SQL queries
------------------

Most importantly, the server configuration specifies if reading and/or writing the data
using SQL queries is enabled. Note that both options are disabled by default. To enable
the data reading, set the ``enable_read_query`` property to true, as shown below.

To enable Data Modification and Data Definition queries set ``enable_write_query`` property
to true. This option should be used with caution, as it can cause unintended loss of data.
Before the query is executed, the user will be asked to review the query and modify it if needed.
This is done through the elicitation mechanism. If the client application does not support
elicitation, the tool will return an error, unless the elicitation
is :ref:`explicitly disabled <disable-elicitation>`.

.. code-block:: json

    {
        "enable_read_query": true,
        "enable_write_query": true
    }

Set a default row limit
------------------------

``execute_exasol_query`` accepts an optional ``row_limit`` parameter that the calling
model can use to preview a sample of results. If the model omits it, the full,
unbounded result set is fetched by default. To guard against accidentally large
result sets, an admin can configure a default row limit that is applied whenever
``row_limit`` is omitted. A ``row_limit`` value passed explicitly by the caller is
always honored as given, regardless of this setting.

.. code-block:: json

    {
        "default_row_limit": 1000
    }

Enable table summarization
--------------------------

The ``summarize_exasol_table`` tool reads actual table data to compute column statistics
and collect sample rows. Because it accesses user data rather than metadata, it is
disabled by default. To enable it, set ``enable_summarize_table`` to true:

.. code-block:: json

    {
        "enable_summarize_table": true
    }

Note that the column description feature must also be enabled (``columns.enable``, which is
the default) because the tool needs column type information to build the statistics query.

Enable query profiling
----------------------

The ``profile_exasol_query`` tool runs a query with Exasol's built-in profiling
enabled and returns the execution plan breakdown from
``EXA_STATISTICS.EXA_USER_PROFILE_LAST_DAY``. This lets the agent diagnose why a
query is slow. The tool is disabled by default. To enable it, set
``enable_query_profiling`` to true:

.. code-block:: json

    {
        "enable_query_profiling": true
    }

Note that the connecting user must have access to the ``EXA_STATISTICS`` system schema.

Choose the query result format
-------------------------------

``execute_exasol_query``, ``profile_exasol_query`` and the ``sample`` field of
``summarize_exasol_table`` return arbitrary, unbounded query rows. By default
(``query_result_format`` = ``"tabular"``), the result is returned as a single object
with the column names listed once and the rows as arrays of values in that same
order, e.g. ``{"columns": ["ID", "NAME"], "rows": [[1, "Alice"]]}``. This avoids
repeating every column name on every row, which is the biggest source of token usage
for wide or long results.

To restore the previous shape, where each row is an object with column names as
keys (e.g. ``[{"ID": 1, "NAME": "Alice"}]``), set ``query_result_format`` to
``"dict"``:

.. code-block:: json

    {
        "query_result_format": "dict"
    }

Disable preprocessor tools
--------------------------

The ``list_exasol_preprocessors`` and ``set_exasol_preprocessor`` tools are enabled by default.
To disable them, set ``enable_preprocessor_tools`` to false:

.. code-block:: json

    {
        "enable_preprocessor_tools": false
    }

Disable SQL dialect tools
--------------------------

The tools providing information about the Exasol SQL dialect (SQL types, system and
statistics tables, keywords, and built-in functions) are enabled by default. To
disable them, set ``enable_dialect_tools`` to false:

.. code-block:: json

    {
        "enable_dialect_tools": false
    }

The ``describe_exasol_system_table`` and ``describe_exasol_statistics_table`` tools also
need the column description feature (``columns.enable``, which is the default). They are
not available when it is disabled.

Hide list or find tools
-----------------------

For each metadata type the server exposes a paired ``list_xxx`` / ``find_xxx`` tool.
Both serve a similar purpose, so keeping both registered wastes context window space.
``list_xxx`` tools return everything that matches the filter in the settings; they are
most useful when the number of database objects is small or the agent needs a complete
inventory. ``find_xxx`` tools perform a keyword search over names and comments; they
are most useful when the database objects have rich documentation that can be searched.

These flags apply to the database metadata tools (schemas, tables, functions, and UDFs).
BucketFS tools are not affected.

If the database is small and well-known, hide the find tools to keep the context lean:

.. code-block:: json

    {
        "enable_find_tools": false
    }

If the database is large or objects have descriptive names and comments, hide the list
tools so the agent is guided toward keyword search instead:

.. code-block:: json

    {
        "enable_list_tools": false
    }

Both settings default to ``true``.

Example: minimal configuration for browsing and querying
----------------------------------------------------------

If the agent only needs to browse the database metadata and run read-only SQL
queries, you can download one of the following ready-made configuration files
instead of writing your own. Both configurations enable ``enable_read_query``,
keep only one of the ``list_xxx``/``find_xxx`` tool pairs, and disable the
preprocessor and SQL dialect tools, which are not needed for this use case.
Trimming the tools this way saves token space: every registered tool's schema
is sent to the model, so leaving out the ones that are not needed keeps the
tool list lean. This matters even more for the ``find_xxx`` tools, since a
keyword search also returns only the matching database objects instead of the
full inventory, saving tokens on every query result too.

* :download:`meta_find_with_select.json` keeps the ``find_xxx`` tools, which
  perform a keyword search over object names and comments. Choose this if the
  database objects have descriptive names and comments to search.
* :download:`meta_list_with_select.json` keeps the ``list_xxx`` tools, which
  return everything that matches the filter in the settings. Choose this if
  the database is small and well-known.

Download whichever file suits your use case and point ``EXA_MCP_SETTINGS`` at
its path, as described in
:ref:`add-server-configuration-to-mcp-client-configuration`.

Enable BucketFS I/O
--------------------

The configuration also specifies if the server can read and write the data from/to
the BucketFS. To enable reading of the directory structure and the content of files, set the
``enable_read_bucketfs`` property to true, as shown below.

To enable writing file operations, such as saving a text in a file, downloading a file from
a provided URL and deleting a file, set ``enable_write_bucketfs`` property to true. Before a
BucketFS writing operation is executed, the user will be asked to check the path where the new
file is going to be saved. If a file or directory exists at this path, the user must explicitly
confirm the deletion of the old file. This, again, is done through the elicitation mechanism.
If the client application does not support elicitation, the tool will return an error, unless
the elicitation is :ref:`explicitly disabled <disable-elicitation>`.

.. code-block:: json

    {
        "enable_read_bucketfs": true,
        "enable_write_bucketfs": true
    }

.. _disable-elicitation:

Enable writing operations without elicitation
---------------------------------------------

The MCP Server provides an option to execute any SQL query or write data to the BucketFS
without elicitation. We recommend enabling this option only in a testing/experimental environment,
where a loss of data is tolerable. **Use extreme caution before disabling elicitation in a
production environment!** You inherit the risk of an LLM hallucinating and performing unexpected
(and irreversible) actions.

To disable elicitation, add the following line:

.. code-block:: json

    {
        "disable_elicitation": true
    }

With elicitation disabled, the BucketFS tools still check the path. For example, the
tools will not write a file in place of an existing directory, or delete a file or a
directory that does not exist. In such a case, the tool returns an error.

Elicitation and the MCP protocol version
----------------------------------------

The way the elicitation works depends on the version of the MCP protocol negotiated with
the client application. Both ways are supported.

With protocol versions up to ``2025-11-25``, the server sends an elicitation request to the
client while the tool is running.

From the protocol version ``2026-07-28``, the tool instead returns a request for the user
input. The client application collects the input and calls the tool again. When a BucketFS
operation needs another confirmation, for example because the user has chosen a path with an
existing file, this round trip repeats. The server passes a sealed request state between the
rounds, which carries the data offered to the user and ties every round to the original tool
call. Please note the following:

- The user has 10 minutes to respond, after which the request state expires and the tool call
  fails.
- The request state is sealed with a key generated when the server starts. If the HTTP server
  runs as several replicas, all rounds of a tool call must reach the same replica.

Enable verbose database errors
------------------------------

By default, the error message returned to the client for a failed database operation is
sanitized (see the Error Handling section in :doc:`tool_list`). Errors in the query itself,
such as a syntax error, or in its result, such as duplicate column names, include the original
error text. All other database errors, for example a failure to connect or to authenticate,
are replaced with a generic message that only names the error type, e.g.
``ExaConnectionFailedError`` or ``ExaAuthError``. The full error details are written to the
server log at the WARNING level.

To help with troubleshooting, the error type and the full error text can be returned to
the client instead:

.. code-block:: json

    {
        "verbose_db_errors": true
    }

**Use this option with caution.** The full error text includes internal details: the database
connection string (DSN), database username, current schema, session id and query text.
A connection failure may also reveal the database hostname, TLS certificate details or
the response of a proxy between the server and the database. We recommend enabling this
option only for a local server (``stdio`` transport) or a deployment where all clients
are trusted. It should not be enabled on a server accessible to untrusted clients. When
this option is enabled, the HTTP server logs a warning at startup.

Set DB object listing filters
-----------------------------

The server configuration settings can also be used to enable/disable or filter the
listing of a particular type of database objects. Similar settings are defined for
the following object types:

* ``schemas``
* ``tables``
* ``views``
* ``functions``
* ``scripts``

The settings include the following properties:

* ``enable``: a boolean flag that enables or disables the listing.
* ``like_pattern``: filters the output by applying the specified SQL LIKE condition to the object name.
  In the pattern, ``%`` matches any number of characters and ``_`` matches any single character.
  For example, ``MY_SCHEMA`` also matches ``MYXSCHEMA``. To match an underscore literally, escape
  it with a backslash. The backslash must be doubled in a json settings file: ``MY\\_SCHEMA``, and
  doubled again if the settings are given inline, as an escaped json text in the MCP Client
  configuration file: ``MY\\\\_SCHEMA``.
* ``regexp_pattern``: filters the output by matching the object name with the specified regular expression.

In the following example, the listing of schemas is limited to only one schema,
the listings of functions and scripts are disabled and the visibility of tables is
limited to tables with certain name pattern.

.. code-block:: json

    {
        "schemas": {
            "like_pattern": "MY\\_SCHEMA"
        },
        "tables": {
            "like_pattern": "MY\\_TABLE%"
        },
        "functions": {
            "enable": false
        },
        "scripts": {
            "enable": false
      }
    }

Set the language
----------------

The language, if specified, can help the tools execute more precise search of requested
database object. This should be the language of communication with the LLM and also the
language used for naming and documenting the database objects. The language must be set
to its english name, e.g. "spanish", not "español".
Below is an example of configuration settings that sets the language to English.

.. code-block:: json

    {
        "language": "english"
    }

Set the case-sensitive search option
------------------------------------

By default, the list and find tools search for the database objects in a case-insensitive
way, i.e. it is assumed that the schema names "My_Schema" and "MY_SCHEMA" refer to the same
schema. If this is undesirable, the configuration setting ``case_sensitive`` should be
set to true, as in the example below.

.. code-block:: json

    {
        "case_sensitive": true
    }

The setting affects only the tools that search for objects, i.e. the ``list_*`` and
``find_*`` tools, where it applies to the ``schema_name`` parameter. The tools that
retrieve a specific object, i.e. the ``describe_*`` tools, ``summarize_exasol_table`` and
``set_exasol_preprocessor``, always require the exact, case-sensitive names, regardless
of this setting. This works like a text search in an editor: the search can ignore the
case, but to use the found text you need to spell it exactly as it was found. In a
query, the usual SQL rules apply: an unquoted identifier is converted to upper case, a
quoted identifier must have the exact case.

The tools make one exception: they match the names of the tables in the system schemas
``SYS`` and ``EXA_STATISTICS`` ignoring the case. These names are all upper case, so they
can't be mixed up.

.. _add-server-configuration-to-mcp-client-configuration:

Add the server configuration to the MCP Client configuration
------------------------------------------------------------

The customised settings can be specified directly in the MCP Client configuration file
using another environment variable - ``EXA_MCP_SETTINGS``:

.. code-block:: json

    {
        "env": {
            "EXA_DSN": "my-dsn",
            "EXA_USER": "my-user-name",
            "EXA_PASSWORD": "my-password",
            "EXA_MCP_SETTINGS": "{\"schemas\": {\"like_pattern\": \"MY_SCHEMA\"}}"
        }
    }

Note that double quotes in the json text must be escaped, otherwise the environment
variable value will be interpreted, not as a text, but as a part of the outer json.

Alternatively, the settings can be written in a json file. In this case, the
``EXA_MCP_SETTINGS`` should contain the path to this file, e.g.

.. code-block:: json

    {
        "env": {
            "EXA_DSN": "my-dsn",
            "EXA_USER": "my-user-name",
            "EXA_PASSWORD": "my-password",
            "EXA_MCP_SETTINGS": "/absolute/path/to/settings.json"
        }
    }

The path should be absolute. A relative path is resolved from the directory the server
was started in, which is often not obvious when an MCP client starts the server.

Default server settings
-----------------------

The following JSON shows the default settings.

.. code-block:: json

    {
        "schemas": {
            "enable": true,
            "like_pattern": "",
            "regexp_pattern": ""
        },
        "tables": {
            "enable": true,
            "like_pattern": "",
            "regexp_pattern": ""
        },
        "views": {
            "enable": false,
            "like_pattern": "",
            "regexp_pattern": ""
        },
        "functions": {
            "enable": true,
            "like_pattern": "",
            "regexp_pattern": ""
        },
        "scripts": {
            "enable": true,
            "like_pattern": "",
            "regexp_pattern": ""
        },
        "enable_list_tools": true,
        "enable_find_tools": true,
        "enable_read_query": false,
        "enable_write_query": false,
        "default_row_limit": null,
        "enable_summarize_table": false,
        "enable_query_profiling": false,
        "enable_preprocessor_tools": true,
        "enable_dialect_tools": true,
        "enable_read_bucketfs": false,
        "enable_write_bucketfs": false,
        "disable_elicitation": false,
        "verbose_db_errors": false,
        "query_result_format": "tabular",
        "language": ""
    }

The default values do not need to be repeated in the customised settings.
