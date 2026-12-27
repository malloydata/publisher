---
section: clients
breaking: no
situation: Clients that branch on `reason` of a 424
before: no reason for a stored secret the server cannot decrypt
after: a query on such a connection answers 424 with the reason `CONNECTION_SECRET_UNREADABLE`; it appears only for a store holding encrypted secrets, which 0.30.0 never writes
action: treat it as `CONNECTION_AUTH_FAILED`: do not retry, and report it to the operator, who sets the key or writes the secret again
---
