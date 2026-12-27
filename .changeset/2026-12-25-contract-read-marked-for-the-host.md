---
"@malloy-publisher/server": patch
---

`api-doc.yaml` marks the read of a version's input contract `x-audience: host`

`GET …/versions/{versionId}/contract` now carries the mark that `GET …/versions/{versionId}/inputs` and the v1 spec's contract read already have, and the security page lists both reads among the routes that a gateway admits for the host and operators only. **No wire change:** Publisher answers exactly what it did. **What to do:** a gateway that reads the marks from the spec now withholds this route from its customers; check that is what you want.
