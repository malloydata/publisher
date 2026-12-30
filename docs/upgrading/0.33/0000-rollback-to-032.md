---
section: operators
breaking: no
situation: A rollback of the store to 0.32.x
before: the store holds no record of an environment's credentials or of which package owns a schema
after: 0.32.x opens a store that 0.33.0 has opened, and ignores both. They are still there when you start 0.33.0 again, except the credentials of an environment that 0.32.x deleted
action: keep the same `store.secretsKey` when you go back
rollback: Go back to 0.32.x, with the same `store.secretsKey`. Syncs deleted by 0.33.0 do not come back, and one you write while 0.32.x runs is deleted, with its secrets, when 0.33.0 opens the store again.
---
