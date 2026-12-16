# Unreleased

## Summary

The tools that describe or summarize a specific database object now require its exact,
case-sensitive name, except for the system tables. The `case_sensitive` setting affects
only the list and find tools.

## Bug Fixes

* #357: Fixed the read queries with the infix `REGEXP_LIKE` predicate being rejected, by updating SQLGlot to version 30
* #363: Fixed the read query validator checking a different statement from the one the database executes
* #364: Fixed the `describe_*` tools merging objects whose names differ only in case, by matching the names exactly when retrieving a specific object
* #365: Fixed `set_exasol_preprocessor` failing for schema and script names containing double quotes
* #373: Fixed a failed `profile_exasol_query` leaving profiling on in the pooled session.
  The tool now always turns profiling off at the end, also if it was on before (a
  change from #223)
* #375: Fixed empty configuration env vars crashing the server with a `StopIteration`, and made the server refuse to start when an auth env var is invalid or conflicts with its legacy name
* #376: Fixed the SaaS BucketFS setup failing when `EXA_SAAS_HOST` is not set, and gave a clear error when `EXA_SAAS_PAT` is missing
* #377: Fixed `EXA_POOL_SIZE=0` breaking every query and leaking database sessions
* #382: Fixed `describe_exasol_custom_functions` failing for functions whose parameters are declared with the optional `IN` keyword, and the describe tools returning quoted parameter names with escaped double quotes (`"a""b"` gave `a""b`)
* #385: Fixed `describe_exasol_system_table` and `describe_exasol_statistics_table` being listed but always failing when the column listing is disabled; they are no longer registered in that case
* #387: Fixed auth parameters that take a single value, such as client secrets, being truncated at a comma or losing a leading double quote
* #390: Fixed the `find_*` tools returning the only candidate in scope as a match even when none of the keywords matched it
* #393: Fixed a number of minor issues in the UDF parsing, database error reporting and documentation

## Refactoring

* #356: Allowed PyExasol versions 2 to 4
* #395: Switched the release workflow to PyPI Trusted Publishing and updated the python-toolbox to version 14
