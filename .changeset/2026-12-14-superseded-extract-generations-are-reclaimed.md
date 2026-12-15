---
"@malloy-publisher/server": patch
---

A standalone run reclaims the extract generations it superseded

Before, a standalone (`auto` mode) run wrote a new `<address>__g<N>` table for every full extract build, and nothing dropped the old ones until their version was archived or deleted. An unversioned package is never archived, so an hourly extract kept one full copy per run, with every snapshot. Since 0.25.1 a chained extract builds in full on every run, which made this grow faster.

Now, once a standalone run commits and its package binds it, Publisher keeps each extract's bound generation and the one before it, and drops every older generation table of that serving line, expiring its snapshots. An incremental extract's old table goes too, once a full rebuild has superseded its chain. It keeps any generation that a committed run off the line (another version's own runs, any orchestrated run), an active run, a loaded copy, or a registered manifest (any unarchived version's, a host-owned version's included, or any unversioned slot's `manifestLocation`, loaded or not) names. A manifest that cannot be read drops nothing. A generation is dropped only once the run that superseded it committed longer ago than the longest query timeout, and never sooner than an hour (a timeout of 0, no limit, leaves the hour). With `query.maxTimeoutMs` 0 a request may set a longer timeout, so the hour is then a fallback, not a guarantee. Each generation dropped logs `Reclaimed a superseded extract generation`, and each generation table dropped counts once in `publisher_materialization_drop_tables_total{tier="extract",occasion="reclaim"}`.

A host-owned version, and a slot bound to a host manifest, are unchanged: their superseded generations are only logged, and the host drops them. Rolling back by deleting runs now reaches back one generation; past that, a loaded copy keeps serving the newer generation it served last until the next run builds again. See [docs/extracts.md](docs/extracts.md#manifest-entries) and [docs/upgrading-to-0.26.md](docs/upgrading-to-0.26.md#extract-storage-and-reclaim).
