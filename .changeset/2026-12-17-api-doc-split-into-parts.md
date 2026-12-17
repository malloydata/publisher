---
"@malloy-publisher/server": patch
---

The API spec is built from parts, so it is no longer in the repository as one file

The served `/api-doc.yaml` describes the same API as before. Its paths and schemas are now in name order, and its first line says which files it was built from. The repository keeps the spec as one file per endpoint group and per schema in `api-doc/`, and a build joins them, so `api-doc.yaml` is no longer at `https://raw.githubusercontent.com/malloydata/publisher/main/api-doc.yaml`. **What to do:** read the spec from a running server at `/api-doc.yaml`, or from the npm package at `https://unpkg.com/@malloy-publisher/server/dist/app/api-doc.yaml`.
