---
"@malloy-publisher/server": patch
---

An environment created through the API is still served after the server root moves

**[fix] An environment created over the API is served from the server root it is in.** Its row stored the absolute path it was created at, so after the whole server root moved (a volume reattached at another mount point, or `docker run -v` with another host path) the server logged `Environment "<name>" not found in config and files missing`, left it out of `GET /api/v0/environments`, and answered `404` for its routes, though its rows and files had moved with the root. When the stored path is gone and `<root>/publisher_data/<name>` exists, the server now serves the environment from there and records that path in its row. An environment the config declares was already served from the root. **What to do:** nothing; restart on the moved root.

Fixes #2222
