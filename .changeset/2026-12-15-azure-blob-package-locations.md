---
"@malloy-publisher/server": patch
---

A package can be installed from Azure Blob Storage, as from GCS and S3

A package `location` (in `publisher.config.json`, or a publish's body) can name Azure Blob Storage, in either form: `https://<account>.blob.core.windows.net/<container>/<path>`, or `abfss://<container>@<account>.dfs.core.windows.net/<path>` for an ADLS Gen2 account. A `<path>` ending in `.zip` is one archive, extracted; any other is a folder whose blobs are downloaded, matched by whole folder, so `.../sales` does not take the blobs under `.../sales-old/`. An ADLS Gen2 account's directory entries are skipped.

**Who is affected:** anyone serving packages from Azure. **What to do:** grant the server's Azure identity **Storage Blob Data Reader** on the container. Publisher signs in with the Azure SDK's `DefaultAzureCredential`, as it uses the host's own credentials for GCS and S3: workload identity on AKS, a managed identity, a service principal in `AZURE_TENANT_ID`, `AZURE_CLIENT_ID` and `AZURE_CLIENT_SECRET`, or `az login` on a developer machine. A location with a query, such as a SAS token, is refused with 400, since the location is stored and returned as the package's `location`. A location that names a missing blob or container answers as a missing GCS or S3 object does. Before this release such a location was refused as an invalid package path, and a publish treated an `https://` one as a Git repository.
