---
"@malloy-publisher/server": patch
---

An extract past its freshness bound is refused with the extract object, and counted

**[fix] A query that reads an extract past its freshness bound answers the extract contract's refusal.** It answered 409 `SOURCE_REFUSED` with `finding.code` `load-table-expired`, as before, but with no `extract` object (v1 `details`), a generic `Source … is refused` message, and no count in `publisher_extract_refusals_total`, so an operator saw zero for the commonest extract outage. It now carries `extract` (`ExtractUnavailableDetails`: the target, its declaration and `modelPath`), the contract's message (`EXTRACT_EXPIRED: the extract into <target> (…) cannot answer: its bound generation is past its freshness bound. …`), and is counted under `reason="expired"`. The status, `reason`, `finding` and `detail.legacyReason` are unchanged, and it is still not retried on another replica. **What to do:** nothing.
