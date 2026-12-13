<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# feederwatch

Winter bird counts at backyard feeders across the US and Canada, from
[Project FeederWatch](https://feederwatch.org): the reference model for the [intro to Publisher](../intro-to-publisher).

## Get the data

The data is downloaded, never committed:

```bash
examples/feederwatch/scripts/fetch.sh          # seasons 2020-21 to 2023-24, about a minute
examples/feederwatch/scripts/fetch.sh --all    # every season since 1988-89
```

It needs `curl`, `unzip` and the [DuckDB command-line tool](https://duckdb.org/docs/installation).
It downloads the May 2024 release from Cornell's site, checks each file's size, and writes
`data/observations.parquet`, `data/sites.parquet` and `data/species.parquet`.

## The model

| File | Holds |
|---|---|
| `species.malloy` | FeederWatch's species list, one row per species code |
| `sites.malloy` | site descriptions, one row per site per season |
| `observations_base.malloy` | the observations table, valid rows only |
| `feederwatch.malloy` | `observations`, joined to species and sites, and `checklists`, one row per checklist |
| `index.malloy` | the published surface: `observations`, `checklists`, `species`, `sites` |

Three choices a modeler could make differently, each stated in the docs where it applies: only
rows FeederWatch marks valid count; a season is named by the year it starts; "species" means full
species.

The eval set for this model is `examples/feederwatch-evals/quality`.

## Credit

Project FeederWatch is operated by the Cornell Lab of Ornithology and Birds Canada. The data
belongs to them and to the thousands of FeederWatch participants who collected it. Thank you.

Bonter, D.N. and E.I. Greig. 2021. Over 30 years of standardized bird counts at supplementary
feeding stations in North America: A citizen science data report for Project FeederWatch.
*Frontiers in Ecology and Evolution* 9: 619682.
https://doi.org/10.3389/fevo.2021.619682

The same dataset is published under CC0 1.0 on Mendeley Data:
https://doi.org/10.17632/cptx336tt5.4
