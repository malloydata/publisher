---
"@malloy-publisher/server": patch
---

Two extract metrics take extract names

**[change] `publisher_storage_build_attribution_skipped_total` is now `publisher_extract_build_attribution_skipped_total`, and `publisher_storage_column_type_mismatch_total` is now `publisher_extract_column_type_mismatch_total`.** Both count extract builds; the `storage` names were the retired storage tier's. Labels and values are unchanged. The unused plan-finding label value `storage_extension_unchained` is gone from `publisher_materialization_plan_findings_total{code}`; nothing produced it. **What to do:** move any dashboard or alert on the old metric names to the new ones.
