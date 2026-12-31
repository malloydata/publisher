---
section: operators
breaking: no
situation: Three texts of the store, in the startup failure and in the log
before: a store on Postgres that this release cannot use fails startup with `publisher.db cannot be used (<code>): …`. A stored secret that no key opens is logged as `The secret of secret connections/<id> …`. A migration that fails gives the database's error alone
after: the first reads `The Postgres store cannot be used (<code>): …`, with the same code and the same remedy, and the text for publisher.db is unchanged. The second reads `The secret of a stored entry …`, and the row is named only in the log line's `ref` field. The third starts with `Migration <number>_<name> failed: `, and where Postgres refuses a drop for what depends on the table (a view of your own over a store table), it adds the database's line that names it
action: an alert that matches `publisher.db cannot be used` for a store on Postgres matches the code (`PUBLISHER_STORE_…`) instead; a log search for `The secret of secret` reads the `ref` field
---
