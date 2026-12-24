---
"@malloy-publisher/server": patch
---

`SSL_CERT_FILE` now also decides which certificates cloud storage is verified against

DuckDB reads of S3, GCS and R2 over HTTPS, and of a DuckLake data path there, now verify the server against the file `SSL_CERT_FILE` names. Before, the file was ignored for cloud storage, which always used the system bundle. The file replaces the system bundle, so if yours holds only a private CA, add the public CAs your storage uses, or cloud storage reads fail certificate verification.

Model and caller SQL on a connection that reads cloud storage can read this file. Keep certificates only in it, never a private key. See [docs/configuration.md](docs/configuration.md).
