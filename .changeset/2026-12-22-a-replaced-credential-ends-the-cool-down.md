---
"@malloy-publisher/server": patch
---

A replaced retrieval key is used at the next request, not after the cool-down

**[fix] After an index build failed, a new key in the credential file starts the build at the next search.** Before, a build that failed (a 401, say) was not tried again for a minute, and a failed rebuild for up to an hour, even when `retrieval.embedding.credentialFile` or `retrieval.llm.credentialFile` had since been replaced with a working key. The same now holds for `search_database_schema` and for the chat model's cool-down. The same key written again still waits. **What to do:** nothing.
