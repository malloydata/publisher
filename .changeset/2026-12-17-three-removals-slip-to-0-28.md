---
"@malloy-publisher/server": patch
---

`stale_ok`, the manifest entry's freshness fields and `origin: preaggregate` stay readable in 0.27.0; their removal moves to 0.28.0

0.27.0 was to remove three deprecated forms that Credible's service still depends on, and each now slips to 0.28.0 with a dated reason in the deprecation register (`docs/deprecations.md`). **`freshness.fallback="stale_ok"`** still reads as `refuse`, with its `freshness-stale-ok-retired` warning: it comes from authors' models, which are scanned and republished first. **`ManifestEntry.freshnessWindowSeconds` and `freshnessFallback`** are still accepted and ignored: the service keeps writing them so a cell can roll back below 0.25.1, and stored manifests carry them. **`origin: preaggregate`** on a manifest entry is still read as `rollup`: the service has sent `rollup` since 2026-12-14, but manifests stored before then keep `preaggregate` until they are redistributed. Nothing changes for a caller; watch `publisher_deprecated_usage_total` for `stale_ok`, `entry_freshness_fields` and `entry_origin_preaggregate` before 0.28.0.
