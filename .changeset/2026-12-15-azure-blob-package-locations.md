---
"@malloy-publisher/server": patch
---

Azure Blob Storage wherever GCS and S3 are read or written: packages, build manifests, input contracts and DuckLake data

A deployment on Azure keeps in Azure Blob Storage what a GCS or S3 one keeps in its bucket, with one location form for each use, as GCS and S3 have one scheme each. Nothing takes an account key, connection string or SAS token: an identity signs every request, the host's own (`DefaultAzureCredential`: workload identity on AKS, a managed identity, an `AZURE_*` service principal, `az login`) or, for DuckLake storage, a configured service principal.

- **A package's `location`** (in `publisher.config.json`, or a publish's body) can be one `.zip` blob, written as a Blob URL, `https://<account>.blob.core.windows.net/<container>/<path>.zip`, downloaded and extracted. A location naming a folder or any other blob is refused with 400. The path is URL text, so `sales%20data/v1.zip` names the blob `sales data/v1.zip`. Before, such a location was refused as an invalid package path, and a publish treated it as a Git repository.
- **A `manifestLocation` and a `contractLocation`** can be a Blob URL naming a blob, and `contractLocationRoots` takes a container prefix in the same form. A missing blob reads as not found, and Azure's 408, 429 and 5xx answers as transient, as for GCS and S3.
- **A DuckLake catalog's data** can live on Azure: `storage.azureConnection` (`provider` `credential_chain` or `service_principal`, `accountName`, optional `chain`) beside a `bucketUrl` in the ADLS Gen2 form, `abfss://<container>@<account>.dfs.core.windows.net/<path>`, on a connection or a storage destination, so extracts and stored tables build and serve from Azure. Its secret is scoped to the catalog's data path like the S3 and GCS ones, and an Azure read the secret does not cover goes unsigned. The default `chain` is `env;workload_identity`: name `managed_identity` only on a host that has one, since elsewhere DuckDB waits about five minutes for it to fail, on every read. A missing `provider` or `accountName` fails the connection when it is used, not the environment it is in. The admin API's catalogs use Azure with `PUBLISHER_ADMIN_STORAGE_PROVIDER=azure_credential_chain` and `PUBLISHER_ADMIN_STORAGE_ACCOUNT_NAME`.
- **`allow.azureCredentialChain`** (`PUBLISHER_ALLOW_AZURE_CREDENTIAL_CHAIN`: `any`, the default, `destinations-only` or `off`) gates DuckLake storage that signs as the host's identity, as `allow.s3CredentialChain` gates S3's.

An `abfss://` location for a package, manifest or contract, and a `contractLocation` with a query or fragment (such as a SAS token), are refused with 400; locations are stored and returned, so a token in one would reach every reader. A package or manifest Blob URL with a SAS query is a signed https link instead, stored without the query.

**Who is affected:** anyone running Publisher on Azure. **What to do:** grant the server's identity **Storage Blob Data Reader** on the containers it reads packages, manifests and contracts from, and **Storage Blob Data Contributor** on a DuckLake catalog's container.
