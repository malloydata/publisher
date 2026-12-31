---
"@malloy-publisher/server": patch
---

A stored table binds only the connection it was built from

**[fix, security-relevant] A stored table is served only to sources on the connection it was built from.** A stored table is keyed by a content address computed from the connection's digest and the source's SQL. When two connections share a digest, identical SQL on both gave their sources one address, and a table built on one connection could be bound to a source on the other, or read while building one. Now:

- An address, or the key the compiler files a table under, that sources on more than one connection share is withheld from all of them, and so is every source that reads one of those sources (transitively) or shares a table with one. None of them is planned, built or served; each answers live, from its own connection. The build plan lists each in `omittedSources` with a new reason: `address_shared_across_connections` for a source whose own address is shared, `upstream_address_shared_across_connections` for one that reads such a source. A host should stop serving and binding whatever it holds at those addresses.
- No bind serves an entry at a withheld address, whatever connection it names, on either tier. No manifest a model compiles over, a query reads over or a build renders over holds one.
- An entry whose `connectionName` names another connection than its address's planned sources is declined on every bind path and is not read as a build's upstream. It is counted on `publisher_served_copy_bind_total` with the new decline reason `connection_mismatch`.
- An entry that names no connection is trusted only when no other configured connection may share its connection's digest. Which connections may share one is read from each connection's own digest, as builds and serves resolve it, without opening the connection: its `fingerprint` from config, else the driver's digest of its configuration (no attach, no catalog, no login). Only a connection reached through a proxy tunnel is opened to read it, under a 5-second timeout. A digest that cannot be read makes its connection a peer of the connections it could collide with (its own driver family, and every fingerprinted connection), never of the whole environment, and it is read again at the next bind or run; a build refused only for want of that reading is `retryable: true`, and says so. Otherwise the entry is declined (`connection_mismatch`). As a build upstream it is never read: a build that reads it fails with the new `SourceFailure.code` `upstream_connection_unproven` (`retryable: false`), and its table is not written. With no planned source at an entry's address (including when no build plan computed), an entry naming a connection whose digest another may share is declined too.
- A source whose connection did not resolve no longer gets an address hashed from an undefined digest, which every such connection's identical SQL shared. It has no address (`address_unresolved` when a run meets it), is not built, and answers live.

**Hosts whose connections may share a digest (one fingerprint, two BigQuery connections in one project, two MotherDuck connections on one database name, …) must set `connectionName` on every manifest entry and build reference.** Credible's control plane must ship that before this release is deployed: until it does, a chained build in such a project whose reference lacks `connectionName` fails with `upstream_connection_unproven`.

**Who is affected:**
- Any deployment where two configured connections can have one digest. That includes connections given one `fingerprint`, and also, with no fingerprint, connections whose driver hashes the same settings. Two BigQuery connections on one project have one digest whatever their credentials, because the driver hashes only the project and setup SQL. Connections configured identically under two names have one digest too.
- Sources whose SQL is identical across such connections now answer live.
- Unnamed manifest entries and references on such connections are no longer bound or read.

**What to do:**
- Give each connection a fingerprint of its own, then rebuild.
- A stored table built before this release over a shared address, or downstream of one, may hold another connection's rows. Its sources answer live from now on, but the table is not rebuilt through Publisher while the connections still share a digest. Once they have distinct fingerprints, rebuild the affected downstream tables.
- The two new `omittedSources` reasons, the new decline reason and the new `SourceFailure.code` `upstream_connection_unproven` are additions to open sets. `OmittedSource.reason` is a plain string in the v0 spec, documented as an open set, so a generated client accepts the new values. The v1 spec has no `omittedSources`.

Covers #2203
