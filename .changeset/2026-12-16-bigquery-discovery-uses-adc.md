---
"@malloy-publisher/server": patch
---

BigQuery schema discovery uses ambient credentials whenever the connection's queries do

**[fix] A BigQuery connection with no key and no impersonation lists its schemas and tables on Application Default Credentials, as its queries already did.** Discovery fell back to ambient credentials only when the `bigqueryConnection` block was empty and `GOOGLE_APPLICATION_CREDENTIALS` was set, so a connection on workload identity, the metadata server or gcloud's own credentials that named a `defaultProjectId`, `billingProjectId`, `location` or `maximumBytesBilled` ran its queries and answered 500 on `/schemas`, `/tables` and `search_database_schema`. Discovery and queries now read the credential from one place: impersonation when `impersonateServiceAccount` is set, which never falls back to ambient credentials; the key when `serviceAccountKeyJson` is set; ambient credentials otherwise. Discovery lists the connection's `defaultProjectId`, else its `billingProjectId`, else the project the credential names. **Who is affected:** BigQuery connections that authenticate without a key and set any other field, the usual GKE deployment. **What to do:** nothing; schema browsing works on the next request.

Covers #1164
