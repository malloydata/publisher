---
id: store-moved-to-another-mount-path
tags: store-migrations, durability, needs-attention
package: mig
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A store moved to another mount path, on other ports, keeps its ledger and serves what it held

A volume can come back at a different mount point, and a server on different
ports. The server root moves as a whole: publisher.db and publisher_data
together. The next boot reads the moved store, applies no migration, and serves
the version published before the move.

## Publisher

## Model anchor/anchor.malloy

```malloy
source: anchor is orders_pg.sql("SELECT 0 as n")
```

## Version mig@1.0.0

```malloy
source: answer is orders_pg.sql("SELECT 1 as n")
```

## Move store

## Restart

## Versions mig

Expect:

| version | latest | archived |
| ------- | ------ | -------- |
| 1.0.0   | true   | false    |

## Query latest

```malloy
run: answer -> { select: n }
```

Expect:

| n |
| - |
| 1 |

## Stop

## Ledger

count: all

## Note (since=2026-12-03)

> This holds for an environment the config declares: its path is derived from
> the server root on every boot. An environment created through the API is
> not: its row keeps the absolute path it was created at, so after the move
> the server reports ready with that environment missing ("Environment ... not
> found in config and files missing"; its routes answer 404 "could not be
> resolved to a path"), its package and connection with it, though every row
> and file is in the moved root. The grammar cannot create an environment
> through the API yet, so that case is a manual repro: create one and publish
> into it, stop, move the root, start with --root at the new path. Filed as malloydata/publisher#2222.

