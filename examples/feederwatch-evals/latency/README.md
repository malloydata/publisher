<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A slow dashboard, the same dashboard made fast, and the run between them

The latency loop (`skills/eval-loop`, `workflows/improve-latency.md`) on every Project FeederWatch
season since 1988-89: 45 million bird counts in local Parquet, read by Publisher's own DuckDB.
It has two packages:

| Folder | What it is |
|---|---|
| `feederwatch-slow/` | The model and a ten-tile dashboard (`dashboard.malloy`), with nothing stored. Every tile reads the counts live. The page takes about half a minute to fill. |
| `feederwatch-fast/` | The same package after the loop: six annotations and two imports (`slow-to-fast.diff`). Once its tables are built, the same page fills in about a second, with the same rows. |

`set/` is the set that drives the loop: no questions, one workload of 32 queries a team runs, 444
times a day. `reports/` keeps what the loop printed at each step. Both runs, `261210054255_5b8717`
(the dashboard) and `261210155008_1f735c` (the slow ad hoc queries, below), are in the history app
in `../recorded-run/`, and `../README.md` says how to open it.

Every time here was measured on one machine, on Publisher 0.23.0, before and after. Use them to
compare the two packages, not as what a hosted deployment would take.

## What happened

1. **Measure.** The workload was replayed on `feederwatch-slow` (`reports/1-measure-baseline.txt`).
   40% of the day's runs took over a second, and the slowest took 16 s. The ten tiles add up to
   27.1 s. The package's DuckDB runs one query at a time, so the page waits for all of them.
2. **Simulate.** The simulator forecast every option from that replay
   (`reports/2-simulate-baseline.txt`). Its pick, `fastest`, stores six tables:
   - a copy of `checklists`, 4 million rows built from the 45 million counts. Five queries read it,
     the 11.5 s country tile among them;
   - four views called by name, `season_summary`, `decade_summary`, `busiest_map_cells` and
     `raptor_seasons`, each a few dozen rows;
   - a rollup of species richness by season, species and state.

   It forecast runs over 1 s falling from 40% to 7%, and the page from 27.1 s to 1.67 s. It also
   predicted that Publisher would refuse every one of those tables unless `index.malloy` imported
   `observations_base.malloy`, where the inherited `where:` is declared. So the candidate adds
   that import.
3. **Check before building.** A replay under `--materialize-simulate` routed every query through
   Publisher's real router, with nothing built (`reports/3-simulate-candidate-served.txt`). All
   ten queries went to the table the forecast named, and none was refused.
4. **After: built and replayed.** `malloy-pub materialize` built the six tables in 33 s, against a
   forecast of 45 s. A replay over them then checked the candidate: all 32 answers unchanged, and
   ten queries faster (`reports/4-measure-confirm.txt`).

| | before | after |
|---|---|---|
| runs over 1 s | 40% | 7% |
| weighted p50 | 709 ms | 26 ms |
| the dashboard's ten tiles, added up | 27.1 s | 1.51 s |
| `dash-country-avg-species` | 11.5 s | 51 ms |
| `dash-season` | 3.86 s | 14 ms |
| `map-grid-cells` | 5.57 s | 23 ms |

### What it left slow, and why

- **Two tiles stay near half a second.** `top_species_2023` (456 ms) groups by a joined field
  (`species.common_name`). The router answers a named view that does so live. `species_share_2023`
  (826 ms) divides by `all()`, which no stored table can answer for another filter.
- **The heavy analysis queries** (10 to 16 s) count distinct checklists or sites at a grain that
  drops the checklist, which no rollup can add up. A stored copy of `observations` would be the
  same 45 million rows, so it would read no faster.
- **The ad hoc queries.** A stored view answers only a call of that view by name, never the same
  query written out. That is why the dashboard's tiles are views. Storing an ad hoc query means
  rewriting its callers to run it by name, which the second run does.

## The second run: storing the slow ad hoc queries

Run `261210155008_1f735c` started from `feederwatch-fast` and took on the slow ad hoc queries the
first run left. `simulate --rewrite-callers` proposed a stored named query for each one no table
answered. The candidate kept the six that a named query could store, and the workload was
rewritten so their callers run them by name (`R measure --confirm ... --rewritten <qids>` compares
each with the baseline's rows for its old text). `heavy-group-trend` stays live: its query nests,
and Publisher never stores a nested result.

It took two candidates (`reports/5-*` to `9-*`):

1. **Candidate 1 put the six named queries in `index.malloy`. Not kept.** The six queries were
   fast, but four dashboard tiles went back to reading the counts live: `map-grid-cells` 19 ms to
   5.6 s, and the ten tiles 1.48 s to 15.0 s. To check whether a stored view or rollup answers a
   query, Publisher 0.23.0 compiles the model again with `observations` read from that table. A
   named query over `observations` anywhere but its own file then fails that compile, so every
   stored view and rollup on it is declined (`view_missing_field`). The answers were all the same,
   so the loop first recorded it as kept, built and checked. It now records a candidate with any query slower
   beyond the band as `slower`, not kept, as `reference/acceptance-check.md` says.
2. **Candidate 2 declared them in `feederwatch.malloy`, beside `observations`. Kept, built and checked.** Every
   stored view and rollup is served again, and the five queries stay fast:

| | before | after |
|---|---|---|
| `widespread-species` | 4.94 s | 15 ms |
| `heavy-yoy-growth` | 4.08 s | 23 ms |
| `by-month-since-2010` | 2.02 s | 14 ms |
| `export-site-seasons` | 1.93 s | 164 ms |
| `near-lab-by-season` | 1.82 s | 31 ms |
| the dashboard's ten tiles, added up | 1.48 s | 1.50 s |
| all 32 queries, added up | 47.2 s | 32.6 s |

The history app's Overview shows this run, the newest: the slowest 5% from 2.02 s to 0.82 s, and
the typical query about the same (25 ms to 26 ms), each weighted by how often the query runs. The
first run's numbers, above, are on that run's page in the app.

`calendar-2023-by-date` stays at about 2 s even by name: it groups by nothing, so it returns one
row, and Publisher never serves such a query from a stored table (an empty result would come back
as one row). The packages here are still the first run's; the second run's edit is in the history
app's candidate page.

## Open the dashboards

You need the data first. It is never committed:

```bash
examples/feederwatch/scripts/fetch.sh --all
for p in feederwatch-slow feederwatch-fast; do
  ln -f examples/feederwatch/data/*.parquet examples/feederwatch-evals/latency/$p/data/   # or cp
done
```

`--all` replaces the four seasons `examples/feederwatch` normally serves, so the quality set's
keys in `../quality/` no longer match it. Run `fetch.sh` without `--all` to go back.

Then publish both packages on any Publisher (0.23.0 or newer), and build the fast one's tables:

```bash
npx @malloy-publisher/server@latest --port 4000        # if you run none

curl -s -X POST http://localhost:4000/api/v0/environments \
  -H 'content-type: application/json' -d '{"name":"latency-demo"}'
for p in feederwatch-slow feederwatch-fast; do
  curl -s -X POST http://localhost:4000/api/v0/environments/latency-demo/packages \
    -H 'content-type: application/json' \
    -d "{\"name\":\"$p\",\"location\":\"$(pwd)/examples/feederwatch-evals/latency/$p\"}"
done
npx -p @malloy-publisher/cli@latest malloy-pub materialize --url http://localhost:4000 \
  --environment latency-demo --package feederwatch-fast --wait
```

The build prints six lines that end `bound; served from its table`. Then open both pages:

- `http://localhost:4000/latency-demo/feederwatch-slow/dashboard`: about 30 s to fill.
- `http://localhost:4000/latency-demo/feederwatch-fast/dashboard`: about 3 s in a browser,
  including the page itself.

Until the build runs, `feederwatch-fast` answers live and is as slow as `feederwatch-slow`.

The run was recorded on a package named `feederwatch-dashboard`. `feederwatch-slow` is that
package as the run found it, and `feederwatch-fast` is the commit it kept, built and checked. The only other
changes are each package's name and description, and each dashboard's title and its paragraph
about what is stored.

## Run it again

`set/eval.toml` points the loop at `feederwatch-slow`, which it edits in place. The run writes
its rows and the history app into the truth package, so copy that package and the set that names
it outside this repository first (`skills/eval-loop/reference/optimizing-locally.md`, "A set whose
truth package is in a repository"):

```bash
W=<scratch>
mkdir -p $W/feederwatch-truth
cp examples/feederwatch-truth/publisher.json examples/feederwatch-truth/truth.malloy $W/feederwatch-truth/
ln -s "$(pwd)/examples/feederwatch-truth/data" $W/feederwatch-truth/data   # fetch.sh fills it
cp -R examples/feederwatch-evals/latency/set $W/set
# In $W/set/eval.toml: [model] repo = "<this repository>/examples/feederwatch-evals/latency/feederwatch-slow",
# [truth] package_dir = "../feederwatch-truth", and under [paths], workdir = "../work".
export R_SET=$W/set R_OUT=$W/opt
cd skills/eval-loop/scripts
python3 eval.py serve truth --set $R_SET --watch-env truth   # watched: the app built into it shows
PUBLISHER_DUCKDB_MEMORY_LIMIT=8GB python3 eval.py serve model --set $R_SET --watch-env local
./R begin --task improve-latency --target feederwatch-slow --origin local
./R measure --workload $R_SET/workloads/team.jsonl   # twice: the noise, then the base
./R measure --workload $R_SET/workloads/team.jsonl
```

Start the model server with a memory limit for its DuckDB, as above. Unset, Publisher gives each
DuckDB instance half the machine's memory divided by eight: 1.5 GB on a 24 GB laptop. The heavy
queries here read 45 million rows and need more, so a replay then fails about a quarter of its
queries with 503 `QUERY_RESOURCES_EXHAUSTED`. A replay with failed queries measures nothing: stop
the server, start it again with the limit, and replay from the start. Use about a third of the
machine's memory (`8GB` on 24 GB).

Everything the run writes then stays in `$W`: the replays, the simulations and the servers' roots
in `$W/work` (`[paths] workdir`; left unset, it is `~/.malloy-eval/set-<hash>`), R's state in
`$W/opt`, the stored rows in `$W/feederwatch-truth/rows`, and the history app in
`$W/feederwatch-truth`.

From there, follow `workflows/improve-latency.md`. At the end, `./R publish-recording --package
$W/feederwatch-truth` builds the history app into the copy, which the truth server shows. Expect different times on another machine, and
expect the same tables and the same unchanged answers.
