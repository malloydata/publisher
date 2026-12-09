---
"@malloy-publisher/server": patch
---

A package with more than ten extracts binds every generation, and a catalog that cannot be read is never read as an unbuilt extract

The checks that bind an extract's generation read the destination's tables and snapshot tags with statements whose rows the connection caps at ten, so in a package with more than ten extracts every generation past the tenth read as not found: `/status` reported it `awaiting_build` ("the generation the manifest names, N, was not found in the destination") and its readers failed 409 `EXTRACT_AWAITING_BUILD`, though the generation was built and committed. Each check now reads its answer as one row. The snapshots that changed each table are read in one scan of the catalog for the whole package, not one per table.

A read of the catalog that fails or times out is no longer read as "not found". A target that served a generation here before keeps serving it, with `problem` saying the catalog could not be read; one that never did reports the new `/status` state `catalog_unreadable`, and its readers get a 503 to retry instead of a 409. See [docs/extracts.md](docs/extracts.md).
