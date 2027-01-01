---
"@malloy-publisher/server": patch
---

A Databricks connection needs `NODE_EXTRA_CA_CERTS` for a private certificate authority

**[breaking] A Databricks connection to a workspace whose certificate comes from an authority that is not in the default trust store connects only when Publisher is started with `NODE_EXTRA_CA_CERTS` naming a PEM file with that authority's certificate.** The Docker image sets this variable to its Amazon RDS bundle, so if you also connect to RDS, name a file that holds both. Every other workspace needs nothing. See [the connections guide](https://github.com/malloydata/publisher/blob/main/docs/connections.md#databricks-behind-a-private-certificate-authority-type-databricks).
