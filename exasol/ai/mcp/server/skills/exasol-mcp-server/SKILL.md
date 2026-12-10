---
name: exasol-mcp-server
description: "Exasol MCP Server usage guide: common workflows for database exploration, query debugging, BucketFS management, and working with UDFs and preprocessors."
tags: ["exasol", "mcp", "workflows"]
---

# Exasol MCP Server

## Optional Tools

Several tools — including `execute_exasol_query`, `profile_exasol_query`, `execute_exasol_write_query`, `summarize_exasol_table`, and all BucketFS tools — are disabled by default and may not appear in the tool list. If a workflow below requires a tool that is not available, do not retry or attempt workarounds: inform the user that the tool is disabled and needs to be enabled by the server administrator.

## Common Workflows

### Schema Exploration

Start broad, then narrow down:

```
1. list_exasol_schemas
   → pick a schema

2. list_exasol_tables_and_views(schema_name=...)
   → pick a table

3. describe_exasol_tables_and_views(schema_name=..., table_names=[...])
   → see columns, types, constraints (pass every table/view needed in one call)

4. summarize_exasol_table(schema_name=..., table_name=...)
   → understand data distribution (if enabled)
```

If you already know roughly what you are looking for, use the `find_*` variants to keyword-search across all schemas at once.

The `describe_*`, `summarize_exasol_table` and `set_exasol_preprocessor` tools need the exact, case-sensitive names of the schema and the objects. Copy the names from the output of the `list_*` and `find_*` tools; don't change their case. For example, a table created as `"orders"` is not found by the name `ORDERS`, and vice versa. The only exception is the system tables in the `SYS` and `EXA_STATISTICS` schemas, whose names can be given in any case.

### Writing and Debugging a Query

```
1. execute_exasol_query(query="SELECT ...")
   → verify the query works and returns expected data

2. profile_exasol_query(query="SELECT ...")
   → check the execution plan if the query is slow
   → look at the EXECUTION_MODE column: COMPILE, EXECUTE, WAIT
   → high COMPILE time → query rewrite or simplification may help
   → high EXECUTE time → check JOIN strategies and data distribution
```

### Discovering and Using UDFs

```
1. list_exasol_user_defined_functions(schema_name=...)
   → see all UDF scripts in a schema

2. describe_exasol_user_defined_functions(schema_name=..., func_names=[...])
   → read source code and parameter declarations (pass every UDF needed in one call)

3. execute_exasol_query(query="SELECT schema.script_name(col) FROM table")
   → invoke the script on data
```

### BucketFS Workflow

All BucketFS paths are relative to the base directory configured for the server.
Use an empty string for the base directory itself; absolute paths and paths with
`..` that point outside the base directory are rejected. The paths returned by the
list and find tools are relative to the base directory too, so they can be passed
to the other BucketFS tools as they are.

The tools that write or delete files don't accept the base directory itself. The
tools that write files also reject paths with spaces or colons.

```
1. list_bucketfs_directories(directory="")
   → see the top-level directories, e.g. ["models", "config"]

2. list_bucketfs_files(directory="config")
   → list configuration files, e.g. ["config/settings.json"]

3. read_bucketfs_text_file(path="config/settings.json")
   → read a file, using a path returned in step 2

4. find_bucketfs_files(keywords=["model", "models"], directory="")
   → search files in all subdirectories, e.g. ["models/v1/model.pkl"]

5. write_text_to_bucketfs_file(path="output/results.txt", content="...")
   → save results or configuration
```

### Checking Built-in Function Behavior

```
1. list_exasol_built_in_function_categories()
   → see function groups (string, numeric, date, ...)

2. list_exasol_built_in_functions(category="string")
   → list functions in a category

3. describe_exasol_built_in_function(name="REGEXP_REPLACE")
   → get the full signature and description
```

---

## Session State

Tool calls may run in different database sessions: the server reuses sessions, but can replace them at any time. Don't rely on session-level settings made with `execute_exasol_write_query` (`ALTER SESSION ...`, `OPEN SCHEMA ...`) in later calls:

- qualify object names with the schema instead of opening a schema;
- use explicit formats in the query (e.g. `TO_CHAR(d, 'YYYY-MM-DD')`) instead of `NLS_*` settings;
- use `profile_exasol_query` for profiling; it always turns profiling off at the end.

The preprocessor is the exception: the one set with `set_exasol_preprocessor` is kept where possible, but it can still be lost, so check it with `list_exasol_preprocessors()` before running queries that depend on it.

---

## Preprocessors

A preprocessor is a special UDF script that runs before each query, transforming the SQL before Exasol executes it. Use cases include macro expansion, automatic schema qualification, and audit logging.

```
1. list_exasol_preprocessors()
   → see available preprocessor scripts

2. set_exasol_preprocessor(schema_name=..., script_name=...)
   → activate for the current session

3. Verify with list_exasol_preprocessors() before running dependent queries
   (the setting may reset if the server reconnects)
```
