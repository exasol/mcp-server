BucketFS Access Setup
=====================

Exasol On-Prem has a separate authentication for BucketFS. It is password-based,
with the username being different from the database username. This presents certain
limitations for the MCP Server running in a multi-user mode. Currently, the MCP Server
can only be configured to access the BucketFS under a single user account. Consequently,
only one BucketFS service and one bucket can be made accessible.

On-Prem configuration
---------------------

+-----------------------+-------------------------------------------------------------+
| Variable Name         | Description                                                 |
+=======================+=============================================================+
| EXA_BUCKETFS_URL      | BucketFS URL, for example "https://demodb.exasol.com:2202". |
+-----------------------+-------------------------------------------------------------+
| EXA_BUCKETFS_SERVICE  | Optional name of the BucketFS service,                      |
|                       | not required in most cases.                                 |
+-----------------------+-------------------------------------------------------------+
| EXA_BUCKETFS_BUCKET   | Optional name of the bucket, defaults to "default".         |
+-----------------------+-------------------------------------------------------------+
| EXA_BUCKETFS_USER     | BucketFS username.                                          |
+-----------------------+-------------------------------------------------------------+
| EXA_BUCKETFS_PASSWORD | Password for the selected bucket.                           |
+-----------------------+-------------------------------------------------------------+
| EXA_BUCKETFS_PATH     | Optional path in the bucket to be used as the base          |
|                       | directory of the tools, defaults to the bucket root.        |
+-----------------------+-------------------------------------------------------------+

The BucketFS tools only have access to the files and directories under the base
directory. All paths passed to the tools are relative to the base directory. The tools
reject absolute paths and paths that use `..` to point outside the base directory.

For an HTTPS URL, the server certificate is verified according to
`EXA_SSL_CERT_VALIDATION` and `EXA_SSL_TRUSTED_CA`, the same variables that are used for
the database connection (see "SSL Options" in :doc:`db_connection_setup`). If
`EXA_SSL_TRUSTED_CA` is set, only the CA certificates it points to are trusted. The other
SSL options do not apply to BucketFS.

SaaS configuration
------------------

In the case of a SaaS backend, the BucketFS shares the authentication with the database.
Currently, there is only one BucketFS service and only one bucket. Therefore, no extra
configuration is required. The only optional configuration element that could be used
is `EXA_BUCKETFS_PATH`, which has the same meaning as in the On-Prem case.

The BucketFS tools need the server's own PAT in `EXA_SAAS_PAT`. They cannot be used
when the PAT is passed in a request header (`EXA_SAAS_PAT_HEADER`).
