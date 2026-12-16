# 2.6.0 - 2026-12-16

## Summary

The tools that describe or summarize a specific database object now require its exact,
case-sensitive name, except for the system tables. The `case_sensitive` setting affects
only the list and find tools.

The server can now run with PyExasol up to version 4, and accepts read queries that use
the `REGEXP_LIKE` predicate.

## Security Issues

This release fixes vulnerabilities by updating dependencies:

| Dependency | Vulnerability | Affected | Fixed in |
|------------|---------------|----------|----------|
| filelock | CVE-2026-144333 | 4.2.9 | 4.3.0 |
| filelock | CVE-2026-144334 | 4.2.9 | 4.3.0 |
| filelock | CVE-2026-144335 | 4.2.9 | 4.3.0 |
| filelock | CVE-2026-144336 | 4.2.9 | 4.3.0 |
| filelock | CVE-2026-144338 | 4.2.9 | 4.3.0 |
| filelock | CVE-2026-144339 | 4.2.9 | 4.3.0 |
| filelock | CVE-2026-144340 | 4.2.9 | 4.3.0 |
| filelock | CVE-2026-144342 | 4.2.9 | 4.3.0 |
| filelock | CVE-2026-144349 | 4.2.9 | 4.3.0 |
| filelock | CVE-2026-144350 | 4.2.9 | 4.3.0 |
| filelock | CVE-2026-144351 | 4.2.9 | 4.3.0 |
| filelock | CVE-2026-144352 | 4.2.9 | 4.3.0 |
| filelock | CVE-2026-144353 | 4.2.9 | 4.3.0 |
| filelock | CVE-2026-144381 | 4.2.9 | 4.3.0 |
| filelock | CVE-2026-144382 | 4.2.9 | 4.3.0 |
| filelock | CVE-2026-144383 | 4.2.9 | 4.3.0 |
| filelock | CVE-2026-144384 | 4.2.9 | 4.3.0 |
| filelock | CVE-2026-144385 | 4.2.9 | 4.3.0 |
| filelock | CVE-2026-144386 | 4.2.9 | 4.3.0 |
| filelock | CVE-2026-144387 | 4.2.9 | 4.3.0 |
| filelock | CVE-2026-144388 | 4.2.9 | 4.3.0 |
| filelock | CVE-2026-144389 | 4.2.9 | 4.3.0 |
| filelock | CVE-2026-144391 | 4.2.9 | 4.3.0 |
| filelock | CVE-2026-144392 | 4.2.9 | 4.3.0 |
| filelock | CVE-2026-144393 | 4.2.9 | 4.3.0 |
| filelock | CVE-2026-144394 | 4.2.9 | 4.3.0 |
| filelock | CVE-2026-144395 | 4.2.9 | 4.3.0 |
| filelock | CVE-2026-144403 | 4.2.9 | 4.3.0 |
| filelock | CVE-2026-144404 | 4.2.9 | 4.3.0 |
| filelock | CVE-2026-144405 | 4.2.9 | 4.2.12 |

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

## Dependency Updates

### `main`

* Updated dependency `pyexasol:1.3.0` to `2.4.1`
* Updated dependency `sqlglot:27.29.0` to `30.40.0`

### `dev`

* Updated dependency `exasol-toolbox:12.0.0` to `14.0.1`
