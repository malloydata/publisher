---
"@malloy-publisher/server": minor
---

A publish is refused when a table path or a SQL text holds a credential

**[breaking] A new publish answers 424 `INPUTS_REFUSED` when a table path or a `.sql()` text in the package holds a password or a signed link.** A credential belongs in a connection's settings, not in a model. **To upgrade,** give a [connection](docs/connections.md) the credentials, write the plain path or table in the model, and publish again. A connection to S3 or Google Cloud Storage takes the bucket's own keys, not a signed link; one to Azure takes the signed link as `sasUrl`; one to a database takes the `password`. For a signed link to somebody else's S3 or Google Cloud Storage bucket, or a password in a web address, copy the file into the package or into storage of your own. To find such texts first, run this in your packages:

```bash
rg -ni "x-(amz|goog)-signature=|[?&]sig(nature)?=|://[^/:@\s]*:[^/@\s]+@|(password|pwd)\s*=" -g '*.malloy' -g '*.malloynb'
```

It is refused for a link signed for S3, Google Cloud Storage or Azure, for a password inside a URL (`postgres://user:password@host`), and for a quoted connection string that has a password next to a host, server, user or database. A filter such as `password = 'x'` is not refused, though the search finds it. Other forms of secret, such as a token in a link, are not found, so do not take a publish that passes as proof that a package holds none.

A version that is already published is not refused: it keeps loading and answering.
