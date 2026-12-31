---
"@malloy-publisher/server": patch
---

Error messages and logs now mask every credential form

**[fix] One redactor masks every text the server sends or writes.** An HTTP error body, an MCP error answer, a compile diagnostic, a log line, check mode's output and the startup stderr lines all pass through the same redaction: URI and libpq passwords, secret-named fields (`private_key_passphrase=`, `passphrase=`, `"privateKey": "…"`, `"password": 123`, `secretAccessKey: …`, `pwd=`), PEM private keys, `Authorization`, `X-Api-Key` and `X-Peaka-Key` headers, bearer tokens and bare JWTs, the credential options of a DuckDB `CREATE SECRET` or `ATTACH`, and a signed URL's credential parameters. Before, some of these surfaces masked only a few of these forms.

- **Responses and check mode's output** also replace every storage location with `<storage path>`: a `gs://`, `s3://`, `az://` or `abfss://` URL, and an HTTPS URL on an object store's host or carrying a presigned or SAS query. Other links, such as documentation links in MCP suggestions, are kept. Every error body is redacted where it is built, so a message that named a storage location (a build manifest that could not be bound, a package installed from a bucket) now shows `<storage path>` there too.
- **Log lines and stderr** keep a URL's scheme, host and path, so an operator sees which object failed, but never its userinfo or signed parameters.
- The admin API's refusal `message` and `detail` are redacted as log lines are.
- A connection's digest, and so every stored table's address, is unchanged.
