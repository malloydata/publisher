---
"@malloy-publisher/server": minor
---

`freshness.fallback="fail"` is retired: a package declaring it stops loading

**[breaking] `freshness.fallback` now takes only `live` (the default) and `stale_ok`.** `fail` never failed a query: past the window it answered live, exactly as `live` does. A package that declares `freshness.fallback="fail"` now fails to load with "`freshness.fallback="fail"` is no longer supported: remove it, or use "live" or "stale_ok"". That covers every place the key can be written:

- a `#@ persist` line on a source, view or named query (`persist-invalid`);
- `#(materialize)` (`materialize-invalid`);
- `#(rollup)` and `#@ preaggregate` (`rollup-invalid`);
- the model file's `## freshness.fallback` or `## materialization.freshness.fallback` (`materialize-invalid`);
- a source served through its base's table that writes its own `#@ freshness.fallback` (`persist-invalid`);
- a `storage=` declaration, on its route, before it is rewritten into an extract (`persist-invalid`, `materialize-invalid`);
- `"fallback": "fail"` in `publisher.json`'s `materialization.freshness`.

A build manifest bound from a `manifestLocation` whose entry carries `freshnessFallback: "fail"` is refused with 422 `MANIFEST_INVALID`, and nothing of it is applied.

**[breaking] Every other invalid `freshness.fallback` value fails too.** A value other than `live` or `stale_ok` (`"bogus"`, say) already failed on a source's own route; it now also fails the load in the places that silently dropped it: the model file's `##` forms, a served-through source's `#@ freshness`, a `storage=` declaration and `publisher.json`. A host manifest entry with any other `freshnessFallback` is refused with 422 `MANIFEST_INVALID`.

**[breaking] An invalid `freshness.window` fails the load everywhere too.** A window that is not a whole number above zero and one unit (`s`, `m`, `h`, `d`, `w`) already failed on a source's own route; it now also fails in `publisher.json`'s `materialization.freshness` (it was dropped), the model file's `## freshness` and `## materialization.freshness` groups (`materialize-invalid`; they were dropped), and a served-through source's own `#@ freshness` (`persist-invalid`). A host manifest entry whose `freshnessWindowSeconds` is not a whole number greater than zero is refused with 422 `MANIFEST_INVALID`. `fail` is dropped from the `freshnessFallback` and `Freshness.fallback` enums of both API specs.

**What to do:** fix any fallback outside `live` and `stale_ok`, and any window that is not a positive duration. Replace `freshness.fallback="fail"` with `freshness.fallback="live"` (the same answers it gave), or remove it. A host stamping `freshnessFallback: "fail"` on its manifests should stamp `live`.
