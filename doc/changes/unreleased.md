# Unreleased

## Summary

The tools that describe or summarize a specific database object now require its exact,
case-sensitive name, except for the system tables. The `case_sensitive` setting affects
only the list and find tools.

## Bug Fixes

* #364: Fixed the `describe_*` tools merging objects whose names differ only in case, by matching the names exactly when retrieving a specific object
* #373: Fixed a failed `profile_exasol_query` leaving profiling on in the pooled session
