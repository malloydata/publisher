# Latency data: what each number is, and where it is stored

Every number the cost model and the history app use, with its unit, the step
that writes it, and what a missing value means. `scripts/costmodel.py` and the
history model (`scripts/history_model.py`) cite this page.

`SCHEMA` in `scripts/record_schema.py` declares these tables, their columns, types,
keys and allowed values; `R` writes the rows and the history model reads them.
An unknown column is dropped, or refused when `R_REFUSE_UNKNOWN_COLUMNS=1` is
set.

**Null is unknown, never zero.** Zero is a measurement: a query that read 0
bytes was answered by a result cache. A sum over some unknown values is null,
or is reported with a count of the unknown ones.

## Per query: `timing`

One row per replayed query, per replay: a history model view over the
replay's Measurement, which `R measure` stores from `query_replay.py`'s
`results.jsonl`. Key: `run_id`, `query_id`.

| Column | Unit | Null means |
|---|---|---|
| `median_ms`, `min_ms`, `max_ms` | ms, the server's execution time over the timed repeats (the warm-up call is not timed). The round trip stands in on a server too old to report execution time | every call failed (`error` says why) |
| `bytes` | bytes the warehouse scanned for the last timed call. 0: a result cache answered | the server did not report bytes (a host older than 0.18.12 behind a proxy, DuckDB) |
| `times_run` | runs of this query a day, as the workload counts them | the workload gave no count. Readers count it once |
| `served_from` | the tiers that answered the timed repeats, sorted and comma-joined (below) | never null on a query that ran |
| `table_id` | the table the path report names for the last timed call | no table answered, or the server sent no path report |
| `engine` | where it ran: `warehouse` (live, or a table in the warehouse) or `lake` (the managed lake) | what answered is unknown |
| `tags` | the case's tags, comma-joined | the case has none |
| `stable` | the repeats returned the same rows | |
| `error` | the first call's error, cut to 1,000 characters | the query ran |
| `served_tier`, `served_mode` | the answering table's tier and mode, from the last timed call's path report | no table answered, or no path report |
| `measured_on` | `table`: the time is the table's. `live`: a table was routed to, but the rows and time came from the warehouse | no table answered, or no path report |
| `served_by_stable` | every timed call was answered the same way | no path report |
| `as_of_form` | the form the --as-of cutoff took in the query (`refine`, ...) | the replay had no --as-of |
| `skipped` | the tables the router passed over, with why (JSON: `kind`, `tableId`, `reason`, ...), cut to 4,000 characters | it passed over none |

`served_from` values, and how the app labels them:

| Value | Label |
|---|---|
| `none` | Live: no table answered |
| `database` | A table in the warehouse |
| `extract` | A table in the managed lake |
| `live_fallback` | A table was chosen and the query fell back to the warehouse |
| two or more, as `database,none` | Mixed: the repeats were answered differently, so the time is not one tier's |

`storage` is the retired name for `extract` (api-doc.yaml, `servedFrom`). It is
read as `extract` and never written.

## Per call: `timing_call`

One row per call a replay sent for a query, in order. Key: `run_id`,
`query_id`, `seq` (from 0). A `timing` row's times are over its `timed` calls.

| Column | Unit | Null means |
|---|---|---|
| `role` | `warmup` (not timed), `timed`, or `other` (a cache-buster, or an --as-of form that did not run, sent again) | |
| `started_at`, `ended_at` | when the call was sent and answered, UTC | |
| `ms` | the server's execution time | a replay from before each call kept it, or the server did not report it |
| `round_trip_ms` | the whole call, network included | |
| `correlation_id` | the call's id; on BigQuery, the job's `query_id` label | the server sent none |
| `bytes` | bytes the warehouse scanned for this call | not reported |
| `error` | the call's error, cut to 4,000 characters. `the call failed` for a replay that kept no text | the call ran |
| `table_id`, `tier` | the table that answered this call, and its tier | no table answered, or not kept |

## Per confirm: `comparison` and `decision`

`R measure --confirm` compares the confirm replay with its base replay
(Compare) and decides by the latency keep rule (Decide), and stores both
with instrument `replay`. `summary.json`'s `compare` is a copy for reading,
not what decides.

| Column | What it is |
|---|---|
| `comparison.candidate_id`, `candidate_run_id`, `base_run_id` | the candidate and the run label of each side |
| `comparison.base_kind` | the base: `beside` (replayed beside the confirm), `same_run` (a replay of the same workflow run) or `baseline` (another run's) |
| `comparison.base_totals_json` `noise` | each query's noise, in ms (`decide_rules.query_noise`): `runs` (the replays of the unchanged model it was measured over, the base last), `across` (the range of its typical time over them), `base_calls` and `confirm_calls` (the range of its timed calls within the base and the confirm replay), `moves` (the largest of the three), `allowed` (the allowance the rule gave: only a query answered live), `control` (each query the change cannot have touched, `decide_rules.untouched`, and how far it moved, after minus before), `times` (each query's typical time in each of those replays, the base first: Decide reads the noise of the typical query from it, over the queries the change could touch), and `refused` (a replay left out, and why: one replayed another way is not the base's noise) |
| `comparison.candidate_id` | the candidate the Comparison is of. Decide refuses to decide another candidate from it (`decide_rules.candidate_refusal`) |
| `scorecard.totals_json` `settings` | how the replay was measured (`cold`, `repeats`, `as_of`, `rows_kept`, `rows_sha_digits`, and `narrowed` or `materialization_mode` when they apply): what Compare holds two sides to (`compare_rules.SETTING_RULES`) |
| `comparison_item.move` | `faster`, `slower` or `within`, by the run's band, floor and its noise (`decide_rules.query_move`: slower past its noise only for a query answered live, faster past its noise whatever answered it); `within` for a query the change cannot have touched. Null: either side did not time the query |
| `decision.result`, `reason` | kept, dropped or undecided, and the reason code (`latency_rule_held` when kept; `no_measured_gain` when every answer held, nothing got slower and nothing it aimed at got faster; `aim_not_measured` when a query it aimed at was not in both replays; `needs_approval` when every rule held and the edit changes the model's code, not only its annotations, or its gain needs callers to change, so a person must approve it). `rule_json` holds the rule's version |
| `decision.detail`, `regressions` | the rule's words with each query it counted, and those queries |
| `decision.rule_version`, `conditions_json`, `aims_json`, `lost_json` | the version of the rule that decided, each condition and its outcome, the queries the candidate aimed at, and the queries it counted lost. Every confirm stores a decision, an undecided one too (aborted, simulated, or no Comparison to read) |

## Per build: `build`

One row per table built. Key: `build_id`. One table holds three kinds of row,
told apart by `recorded_from`:

- `replay`: a table the package had built when a replay ran (`R measure` on a
  latency task, from the newest materialization's manifest).
- `production` and `forecast`: no writer yet; an option's totals are on
  `option` (below).

| Column | Unit | Null means |
|---|---|---|
| `run_id`, `candidate_id`, `simulation_id`, `option` | ids of the replay, candidate or simulation it came from | not from one |
| `source`, `kind`, `grain` | the source, its table kind (`persist`, `materialize`, `rollup`, `view`, `query`, `extract`), and a rollup's grain, comma-joined | |
| `table_id` | the materialized table's id | not reported |
| `physical_table` | the table's name in its database (`physicalTableName`) | not reported |
| `storage_destination` | where it is stored | the source's own warehouse |
| `started_at`, `ended_at` | timestamps of the build | not reported |
| `build_ms` | ms to build this one table | not reported (the host reports one time per build, not per table) |
| `rows` | rows in the built table: the build's report, else a stats read of the table after the replay | not reported, the table was gone, or the database gave only an estimate |
| `scanned_bytes` | bytes the build read from the warehouse | not reported (DuckDB, a reused table) |
| `stored_bytes` | bytes the table takes in storage, from a stats read of the table after the replay | not reported: the database's catalog does not record it, or the table was gone |
| `status` | `built`, `failed`, `building` or `unknown` | |
| `error` | why it failed, cut to 1,000 characters | it did not fail |
| `refresh` | its refresh schedule, or `none` | not known |
| `serving_state` | `serves`, `awaiting_build` or `live` | not known |
| `data_as_of` | the time its data is as of, as the server wrote it | not reported |

A missing build time is null with status `unknown`, never 0 and never
`built`. Two tables of one source are two rows. Estimate a missing number in
the forecast, never here.

## Per source: `source_size`

How large a source or one of its tables is, each time it was measured. Key:
`target`, `source`, `kind`, `grain`, `measured_at`. Readers take the newest
row per source, kind and grain.

| Column | Unit | Null means |
|---|---|---|
| `kind` | `source` (the source's own rows) or the kind of table `simulate` counted (`rollup`, `materialized`, `extract`) | |
| `grain` | a rollup's grain, comma-joined; `all` for every row | |
| `measured_at` | when it was measured, or when the value was recorded | |
| `rows` | rows | the count failed (`error` says why) |
| `bytes` | bytes | not measured |
| `method` | `replay_count` (a replay's `count()` per source), `simulate_count` (`simulate --count-rows`), `eval_toml` (`[performance] source_bytes`) | |
| `counted_at` | when a replay's count ran | not a replay count, or one recorded before this was kept |
| `as_of` | the `--as-of` cutoff a replay counted to: rows at or before it, as the replay's queries read them | the count took every row the source held when it ran |

Compare two counts of one source only at the same `as_of`.

Writers: `R measure` on a latency task, from the replay's `source_rows`;
`R options`, from the simulation's `row-counts.json` and the set's
`source_bytes`.

## Per price: the price card on `workflow`

The prices a workflow run priced its options with (`R options`): the
simulation's own objective in `options.json`, else the set's `[performance]`.
They are columns of the run's `workflow` row: `price_card_at` (when) and
`costmodel.PRICE_CARD`. Readers take the newest card per target. In the history model, `prices` gives every target a row: its
newest card (`basis` `price_card`), or, with no card, BigQuery on demand's
public list prices (`basis` `list_price`, `costmodel.LIST_PRICES`). The
newest card decides even when it leaves a price unset: `R options` always
writes one, so a run whose set has no `[performance]` prices stores a card
whose prices are empty, and that price is unknown, not a list price.

The simulator fills prices the same way (`costmodel.with_list_prices`): a
warehouse whose billing the set does not name bills by bytes, and an unset
byte or storage price is the list price, when a config names a BigQuery
connection for the model and leaves none of its connections' types unknown.
Otherwise the options report bytes and no dollars. A price the set gives wins. Time or
fixed-fee billing, and the managed lake, get no list price: unset stays
unknown. `price_basis` is `list_price` when any price came from the list, and
`list_priced` names those prices.

| Column | Unit | Null means |
|---|---|---|
| `warehouse_billing` | `bytes`, `time`, `uptime` or `fixed` (reference/cost-model.md) | nothing is priced |
| `usd_per_tib_scanned`, `usd_per_tb_scanned` | USD per 2^40 or per 10^12 bytes scanned | not set: bytes are not priced |
| `min_bytes_per_query` | bytes; BigQuery bills at least 10 MiB | not set: 10 MiB |
| `free_tib_per_month` | TiB the billing account scans free each month, taken off the day's cost over 30 days | not set: nothing is taken off |
| `usd_per_compute_hour` | USD per hour the warehouse runs (`uptime`) | not set: time is not priced |
| `auto_suspend_seconds`, `min_resume_seconds`, `active_hours_per_day` | s, s, h: the `uptime` inputs | not set: the simulator's defaults (600 s, 60 s, 10 h) |
| `usd_per_gb_month` | USD per 10^9 bytes stored in the warehouse a month | not set: storage is not priced |
| `lake_usd_per_compute_hour`, `lake_usd_per_gb_month` | USD per hour the managed lake reads or writes a table it stores, per 10^9 bytes it stores a month | not set: unknown, never $0 |
| `lake_free_compute_hours_per_month`, `lake_free_storage_gb` | the organization's monthly free allowance | none |
| `table_read_ms`, `stored_scan_rows_per_second`, `stored_distinct_rows_per_second`, `build_factor` | ms; rows a second; a ratio: the read and build speeds a check measured | not measured: a large stored copy has no forecast |
| `max_query_ms`, `max_staleness_hours` | ms; hours: the limits options are judged against | no limit |
| `price_basis`, `list_priced` | `price_card` or `list_price`; the comma-separated prices taken from the list | an older card: read it as `price_card` |

A cost per query on a warehouse billed by `uptime` is null by design: one
query has no cost of its own (`costmodel.warehouse_usd` prices the day). On
one billed by `time` every dollar is null (`cost-model.md`).

## Per forecast: `option` and `option_query`

`R options` copies a simulation's `options.csv` and `predictions.csv`. Key:
`simulation_id`, `option` (and `query_id` per query).
Those of tables written by hand (`simulate --tables`) have a `simulation_id`
ending in `-hand-tables`, and are never the run's choice.

- `option`: per option, latency before and after in ms (`p50_*`, `p95_*`),
  `slow_share_*` (a fraction of runs over `slow_query_ms`), one refresh of all
  its tables (`build_ms`, `build_bytes`), `refreshes_per_day`, the day's build
  time and budget (`build_ms_per_day`, `max_build_ms_per_day`), the
  warehouse's day (`warehouse_bytes_per_day`, `warehouse_ms_per_day`) with
  its least and most (`_low`, `_high`, null when that end is unknown) and
  whether the bytes are `measured`, `estimated` (a dry run's among them) or
  `predicted` (`warehouse_bytes_basis`), the
  reads that pay for one refresh (`break_even_reads_per_refresh_low`,
  `_high`), the reads a log counted between refreshes (`reads_per_refresh`)
  and whether they pay (`pays_for_builds`, never a reason to refuse),
  `stored_bytes`, the day's dollars (`usd_per_day`, its `_low` and `_high`, and its three parts), and
  `price_basis` (`list_price` when any warehouse price is the public list
  price, else `price_card`).
  `stored_bytes` is null when any table's size is unknown
  (`stored_bytes_unreported`); the build columns are null when a table's
  source has no timed query (`build_untimed`), and an unknown build time
  neither passes nor fails the budget. A dollar column is null when a price
  or a number it prices is unknown; a known cost ranks before an unknown one.
- `option_query`: per option and replayed query, `before_ms` and
  `predicted_ms` (ms for one run), `covered` (a table of the option answers
  it), `stored_table`, and when none does why (`missed_because`, the
  simulator's `why_not`) with the code it starts with (`missed_code`), and
  `bytes` the warehouse reads for it with the option (0 when a table
  answers). On `option`, why it does not fit the limits is
  `infeasible_because`.

## Per domain: `domain_result`

One row per option and domain (`R options`, from the simulation's
`domains.csv`; `scripts/domains.py` holds the rules; domains and targets are
in `query-performance.md` section 2). Key:
`simulation_id`, `option`, `domain`, `recorded_from`.

| Column | Unit | Null means |
|---|---|---|
| `recorded_from` | `forecast` (a simulation's) or `replay` (what a replay of the built option measured) | |
| `serving` | where stored tables live: `[performance] serving` | not recorded |
| `freshness_hours`, `tail_ms` | h; ms: the domain's targets, its own `[performance.domain.<name>]` or the package's | |
| `staleness_hours`, `refreshes_per_day` | h; builds a day: how often the option refreshes the domain's tables | the option stores no table of the domain: it is answered live |
| `p95_ms`, `p95_basis` | ms: the slowest 5% of the domain's runs, each query counted as often as it runs; `measured` when every query's time is measured, `forecast` when any is predicted | no query of the domain ran |
| `queries`, `runs_per_day` | the domain's replayed queries, and their runs a day in the workload | |
| `slowest_tile`, `slowest_tile_ms` | the query id of the domain's slowest report tile, and its time on its slowest repeat (`max_ms`); a forecast tile has one number, its predicted time | the domain has no report tile |
| `slowest_report`, `report_load_ms`, `report_tiles` | the domain's slowest report to load, its load time in ms and its tiles | the domain has no report tile |
| `report_load_basis` | `estimate` (`query-performance.md` section 2) | no report |
| `option_usd_per_day`, `price_basis` | USD a day for the whole option, as `option.usd_per_day`: tables are shared across domains, so it is not split; where its prices came from | a price it needs is unknown |
| `meets` | the option meets the domain's freshness and tail targets | |
| `target_missed_because` | each target it misses, naming the domain and the tile, report or query (the simulator's `why_not`) | it meets them |
| `closest` | no option met every target, and this one misses by least | |
| `chosen` | the option the objective picked: the cheapest that meets every target, else the closest | |
