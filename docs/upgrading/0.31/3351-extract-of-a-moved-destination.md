---
section: clients
breaking: yes
situation: A query on an extract whose storage destination was moved after the extract was built
before: 409 `SOURCE_REFUSED` where no table is found at the new place
after: 503 `STORED_TABLE_UNAVAILABLE` with `Retry-After: 60`, until the extract is built at the new place. Its target reports `awaiting_build`
action: build the extract again, or move the destination back. Retry a 503 after its `Retry-After`, as for any other 503
rollback: 0.30.x answers 409 `SOURCE_REFUSED`, and not a 503, for an extract whose storage destination was moved after its build.
---
