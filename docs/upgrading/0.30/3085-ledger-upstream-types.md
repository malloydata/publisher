---
section: clients
breaking: no
situation: A host that keeps the ledger of incremental tables
before: a ledger entry has no record of the upstream column types
after: a ledger entry gains an optional `upstreamTypes`: the column types its table's last full build read
action: keep returning each ledger entry whole; if the value is missing, the table is rebuilt in full once
---
