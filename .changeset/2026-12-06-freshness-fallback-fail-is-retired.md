---
"@malloy-publisher/server": minor
---

`freshness.fallback="fail"` is retired: a package declaring it stops loading

**[breaking] `freshness.fallback` now takes only `live` (the default) and `stale_ok`.** `fail` never failed a query: past the window it answered live, exactly as `live` does. A package that declares `freshness.fallback="fail"` now fails to load with "`freshness.fallback="fail"` is no longer supported: remove it, or use "live" or "stale_ok"". That covers every place the key can be written:

- a `#@ persist` line on a source, view or named query (`persist-invalid`);
- `#(materialize)` (`materialize-invalid`);
- `#(rollup)` and `#@ preaggregate` (`rollup-invalid`);
- the model file's `## freshness.fallback` or `## materialization.freshness.fallback` (`materialize-invalid`);
- `"fallback": "fail"` in `publisher.json`'s `materialization.freshness`.

A build manifest bound from a `manifestLocation` whose entry carries `freshnessFallback: "fail"` is refused with 422 `MANIFEST_INVALID`, and nothing of it is applied. `fail` is dropped from the `freshnessFallback` and `Freshness.fallback` enums of both API specs.

**What to do:** replace `freshness.fallback="fail"` with `freshness.fallback="live"` (the same answers it gave), or remove it. A host stamping `freshnessFallback: "fail"` on its manifests should stamp `live`.
