<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# FeederWatch evals

Evaluation material for the FeederWatch models, and two recorded runs you can read without running anything.
An earlier evaluation loop made them. The one there is now is `skills/eval-loop`, and it does not read this set. Publisher never loads this folder by
default.

| Folder | What it is |
|---|---|
| `quality/` | The 88-question set for `examples/feederwatch`: questions and goldens only. |
| `latency/` | A slow dashboard (`feederwatch-slow/`), the same one made fast (`feederwatch-fast/`), the change between them (`slow-to-fast.diff`), the workload that drives the loop (`set/`) and what the loop printed (`reports/`). Its README tells the latency run. |
| `recorded-run/` | The history app (`feederwatch-optimization/`) with both runs' rows, the quality run's records (`runs/`) and its kept edit (`edits/`). Its README tells the quality run. |

The two runs, as the app's Overview reports them:

- **Quality**, two improve steps:
  - run `261210054637_6875a5`: answers right went from 74–81 to 83–84 of 88, after one edit to
    three field descriptions;
  - run `261210152943_6f55a8`: a person repaired two goldens and named three gaps in the
    model, and one edit took answers right from 83–84 to 86–87 of 88.
- **Latency**, two improve steps:
  - run `261210054255_5b8717`: the typical query went from 0.71 s to 0.03 s, and the slowest 5%
    from 11.5 s to 2.02 s. The dashboard's ten tiles went from 27.1 s to 1.51 s;
  - run `261210155008_1f735c`: six slow ad hoc queries were stored as named queries. The slowest
    5% went from 2.02 s to 0.82 s, and the typical query stayed about the same (25 ms to 26 ms).
    The Overview's before-and-after charts show this run, the newest.

Earlier runs, including an older latency run on `examples/feederwatch`, are in git history.

## Open the app

`recorded-run/feederwatch-optimization/` is a package. It is not committed, because it is about
12 MB: `scripts/fetch-recording.sh` downloads it (1.5 MB) and checks its checksum. Then it needs
only a running Publisher (0.22.1 or newer): no Python, no bird data, no second server.

```bash
# 0. Fetch the app (does nothing if it is already there).
examples/feederwatch-evals/scripts/fetch-recording.sh

# 1. Any Publisher you already run will do. If you have none:
npx @malloy-publisher/server@latest --port 4000

# 2. Give the recording its own environment, then load the package by its absolute path.
curl -s -X POST http://localhost:4000/api/v0/environments \
  -H 'content-type: application/json' -d '{"name":"recordings"}'
curl -s -X POST http://localhost:4000/api/v0/environments/recordings/packages \
  -H 'content-type: application/json' \
  -d "{\"name\":\"feederwatch-optimization\",\"location\":\"$(pwd)/examples/feederwatch-evals/recorded-run/feederwatch-optimization\"}"
```

Then open
`http://localhost:4000/environments/recordings/packages/feederwatch-optimization/index.html?target=feederwatch`.
Every page says at the top that it is a recording. Each page below is that address plus the part
after `#`.

| What | Page |
|---|---|
| How it works (opens first) | `#/` |
| Both before-and-afters | `#/overview` |
| Quality over time, both improve steps | `#/quality` |
| The first quality run: measure, improve, measure after | `#/run/261210054637_6875a5` |
| Its one candidate, kept | `#/candidate/261210054637_6875a5_c1` |
| The second quality run: two goldens repaired, then improve | `#/run/261210152943_6f55a8` |
| Its one candidate, kept | `#/candidate/261210152943_6f55a8_c1` |
| The latency run: measure, simulate, candidate, then after: built and replayed | `#/run/261210054255_5b8717` |
| Its one candidate, with query-by-query times | `#/candidate/261210054255_5b8717_c1` |
| Latency, before and after | `#/latency` |

The app shows one target at a time, and its Overview shows that target's newest quality and
latency results. The latency run was recorded on a package named `feederwatch-dashboard`. Its
rows are filed here under `feederwatch`, the quality run's target, so one Overview shows both.
That is the only change to its rows.

The app shows goldens and answers to the person reading it. That is fine here: every golden is
already in `quality/`.
