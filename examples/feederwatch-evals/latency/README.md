<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A slow dashboard, the same dashboard made fast, and the run between them

The latency loop (`skills/eval-loop`, `workflows/improve-latency.md`) on every Project FeederWatch
season since 1988-89: 45 million bird counts in local Parquet, read by Publisher's own DuckDB.
It has three parts:

| Folder | What it is |
|---|---|
| `feederwatch-slow/` | The model and a ten-tile dashboard (`dashboard.malloy`), with nothing stored. Every tile reads the counts live. The page takes about half a minute to fill. |
| `feederwatch-fast/` | The same package after the loop: six annotations and two imports (`slow-to-fast.diff`). Once its tables are built, the same page fills in about a second, with the same rows. |
| `feederwatch-latency-run/` | The recorded run that turned one into the other, as the history app. |

`reports/` keeps what the loop printed at each step. `set/` is the set that drives it: no
questions, one workload of 32 queries a team runs, 444 times a day.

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
4. **Build and confirm.** `malloy-pub materialize` built the six tables in 33 s, against a forecast
   of 45 s. A replay over them then confirmed the candidate: all 32 answers unchanged, and ten
   queries faster (`reports/4-measure-confirm.txt`).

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
  query written out. That is why the dashboard's tiles are views. The simulator stores an ad hoc
  query only with `--answers`, because the change would have to rewrite its callers, and a replay
  of the workload could not confirm it.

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

## Open the recording

`feederwatch-latency-run/` needs no data and no build:

```bash
curl -s -X POST http://localhost:4000/api/v0/environments \
  -H 'content-type: application/json' -d '{"name":"recordings"}'
curl -s -X POST http://localhost:4000/api/v0/environments/recordings/packages \
  -H 'content-type: application/json' \
  -d "{\"name\":\"feederwatch-latency-run\",\"location\":\"$(pwd)/examples/feederwatch-evals/latency/feederwatch-latency-run\"}"
```

Then open
`http://localhost:4000/environments/recordings/packages/feederwatch-latency-run/index.html?target=feederwatch-dashboard`,
plus the part after `#` below.

| What | Page |
|---|---|
| The run: measure, simulate, candidate, confirm | `#/run/261210054255_5b8717` |
| The candidate, its diff and query-by-query times | `#/candidate/261210054255_5b8717_c1` |
| Latency, before and after | `#/latency` |

The run was recorded on a package named `feederwatch-dashboard`, the name the app shows.
`feederwatch-slow` is that package as the run found it, and `feederwatch-fast` is the commit it
confirmed. The only other changes are each package's name and description, and each dashboard's
title and its paragraph about what is stored.

## Run it again

`set/eval.toml` points the loop at `feederwatch-slow`, which it edits in place:

```bash
export R_SET=$(pwd)/examples/feederwatch-evals/latency/set R_OUT=<scratch>/opt
cd skills/eval-loop/scripts
python3 eval.py serve truth --set $R_SET          # examples/feederwatch-truth, which fetch.sh fills
python3 eval.py serve model --set $R_SET --watch-env local
./R begin --task improve-latency --target feederwatch-slow --origin local
./R measure --workload $R_SET/workloads/team.jsonl
```

From there, follow `workflows/improve-latency.md`. Expect different times on another machine, and
expect the same tables and the same unchanged answers.
