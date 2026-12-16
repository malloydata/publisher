---
"@malloy-publisher/server": patch
---

Azure Blob Storage wherever GCS and S3 are read or written: packages, build manifests, input contracts and DuckLake data

A deployment on Azure keeps everything in Azure Blob Storage that a GCS or S3 one keeps in its bucket. Locations are written in either form, `https://<account>.blob.core.windows.net/<container>/<path>` or `abfss://<container>@<account>.dfs.core.windows.net/<path>` (an ADLS Gen2 account), and nothing takes an account key, connection string or SAS token: an identity signs every request, the host's own (`DefaultAzureCredential`: workload identity on AKS, a managed identity, an `AZURE_*` service principal, `az login`) or, for DuckLake storage, a configured service principal.

- **A package's `location`** (in `publisher.config.json`, or a publish's body) can name an Azure blob or folder. A `<path>` ending in `.zip` is one archive, extracted; any other is a folder whose blobs are downloaded, matched by whole folder, so `.../sales` does not take the blobs under `.../sales-old/`. An ADLS Gen2 account's directory entries are skipped. Before, such a location was refused as an invalid package path, and a publish treated an `https://` one as a Git repository.
- **A `manifestLocation` and a `contractLocation`** can be an Azure URL naming a blob, and `contractLocationRoots` takes an Azure container prefix in either form, which admits a location written in the other. A missing blob reads as not found, and Azure's 408, 429 and 5xx answers as transient, as for GCS and S3.
- **A DuckLake catalog's data** can live on Azure: `storage.azureConnection` (`provider` `credential_chain` or `service_principal`, `accountName`, optional `chain`) beside a `bucketUrl` of `abfss://<container>@<account>.dfs.core.windows.net/<path>`, on a connection or a storage destination, so extracts and stored tables build and serve from Azure. Its secret is scoped to the catalog's data path like the S3 and GCS ones, and an Azure read the secret does not cover goes unsigned. The admin API's catalogs use Azure with `PUBLISHER_ADMIN_STORAGE_PROVIDER=azure_credential_chain` and `PUBLISHER_ADMIN_STORAGE_ACCOUNT_NAME`.
- **`allow.azureCredentialChain`** (`PUBLISHER_ALLOW_AZURE_CREDENTIAL_CHAIN`: `any`, the default, `destinations-only` or `off`) gates DuckLake storage that signs as the host's identity, as `allow.s3CredentialChain` gates S3's.

**Who is affected:** anyone running Publisher on Azure. **What to do:** grant the server's identity **Storage Blob Data Reader** on the containers it reads packages, manifests and contracts from, and **Storage Blob Data Contributor** on a DuckLake catalog's container. A location with a query, such as a SAS token, is refused with 400, since locations are stored and returned.
