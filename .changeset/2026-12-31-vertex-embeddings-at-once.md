---
"@malloy-publisher/server": patch
---

Embedding through Vertex AI's `gemini-embedding` models sends 8 requests at a time (#3553)

These models take one text in each request, and the requests went one after another, so the first search index of a large package could take hours. A 429 is retried with backoff, for that request alone.
