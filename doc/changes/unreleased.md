# Unreleased

## Summary

## Features

* #379: Made the On-Prem BucketFS tools use the trusted CA from `EXA_SSL_TRUSTED_CA`; if it is set, BucketFS trusts only this CA, so a BucketFS certificate from another CA requires a bundle with both
