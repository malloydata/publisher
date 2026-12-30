---
section: operators
breaking: yes
situation: A connection or storage destination whose two stored copies differ, because 0.26.1 or earlier changed it after a rollback
before: the server uses the copy in `settings`, and 0.31.3 warns at each start
after: the first start keeps one copy, whole, and warns `store_entry_copies_differed`. It is `config` if that has every secret field, else `settings` ([one copy of each entry](../../local-state.md#one-copy-of-each-entry)). An entry it cannot settle is named by `store_entry_not_settled` and fails alone
action: look for the start warning of 0.31.3, and send the entry again with its secrets. That leaves one copy. 0.31.3 does not warn when the only difference is a secret that `config` lacks, such as a password cleared after the rollback: the first start of 0.32.0 warns of it and keeps the password. Send the entry again to clear it
check: Search the start log of 0.31.3 for "two copies that differ".
---
