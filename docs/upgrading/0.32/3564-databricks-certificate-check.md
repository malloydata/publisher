---
section: operators
breaking: yes
situation: (0.32.6) A Databricks connection to a workspace whose certificate comes from an authority that is not in the default trust store, with Publisher run under Node (`npx`), or under Bun (the Docker image, a clone) with `NODE_TLS_REJECT_UNAUTHORIZED=0`
before: it connects without `NODE_EXTRA_CA_CERTS`
after: it connects only when `NODE_EXTRA_CA_CERTS` names that authority's certificate. Without it the connection fails, and `POST /connections/test` returns the driver's message. Under Bun, `NODE_TLS_REJECT_UNAUTHORIZED=0` turns the check off for statements only: with it, and without the certificate, a connection with a token still answers, but where the sign-in or file server presents such a certificate too, one that signs in with OAuth fails, and so does a result large enough to come in files. Every other workspace is as before
action: start Publisher with `NODE_EXTRA_CA_CERTS` naming a PEM file that holds that authority's certificate. The Docker image sets the variable to its Amazon RDS bundle, so name a file that holds both if you also connect to RDS ([Databricks behind a private certificate authority](../../connections.md#databricks-behind-a-private-certificate-authority-type-databricks))
check: Find Databricks connections to a workspace whose certificate comes from an authority that is not in the default trust store.
---
