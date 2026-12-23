---
"@malloy-publisher/server": patch
---

Eval skills: older commands are removed

The eval skills now have one way to improve a model: `workflows/improve-quality.md` and `workflows/improve-latency.md` in the `eval-loop` skill. The agent you talk to makes each edit, and `record.py` (`R`) measures it and decides. The commands that did the same work another way are gone.

| Gone                                                                                    | Use instead                                                                   |
| --------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------- |
| `eval.py improve`, `eval.py experiment`, `eval.py routine --mode improve`               | the two improve workflows; `eval.py optimize` runs improve-quality unattended |
| `eval.py ingest`, `local-history`, `hosted-history`, `build-set`, `judge-sample`        | the `sample-logs` workflow, which seeds a question set from logs              |
| `eval.py history`, `history-export`, `predict`, `outcomes`, and `simulate --to-history` | the history app, which `R publish-recording` builds from every run            |
| `run_baseline.py --coverage` and `--no-coverage`                                        | `check_coverage.py`, run on its own. A run no longer pays for this check      |
| `convert_set.py`, `R backfill`                                                          | nothing: older sets and records are not converted. Start a new one            |
| `R candidate-status`, `R parquet`                                                       | nothing: `R pr` records the pull request, and `R push` loads the rows         |

**What to do:** in `eval.toml`, delete the `[optimization]` section and the `versioning` line under `[model]`. A command that reads the file now refuses either one by name. `eval.py export` writes seven tables, without `eval_improve_attempts`.
