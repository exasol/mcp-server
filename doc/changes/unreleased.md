# Unreleased

## Summary

## Features

* #379: Made the On-Prem BucketFS tools use the trusted CA from `EXA_SSL_TRUSTED_CA`; if it is set, BucketFS trusts only this CA, so a BucketFS certificate from another CA requires a bundle with both
* #359: Made the server fail at startup, naming the provider and the cause, if the auth provider selected in `FASTMCP_SERVER_AUTH` is misconfigured, including when both a JWT and an introspection token verifier are configured for it, instead of running without authentication or with an arbitrary verifier

## Bug Fixes

* #359: Made `FASTMCP_SERVER_AUTH` accept the documented name `exa.fastmcp.server.auth.oauth_proxy.OAuthProxy` again, which stopped working with the upgrade to FastMCP 3
