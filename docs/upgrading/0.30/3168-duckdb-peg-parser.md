---
section: authors
breaking: yes
situation: SQL on a DuckDB connection that calls `enable_peg_parser` or `disable_peg_parser`
before: accepted up to 0.29.5; 0.29.6 already refuses it
after: DuckDB 2.0.1 has neither function, so a package that calls one does not load, a connection whose `setupSQL` calls one cannot be used, and raw SQL you send that calls one answers an error
action: remove the call
check: Search your models and each `setupSQL` for `peg_parser`.
---
