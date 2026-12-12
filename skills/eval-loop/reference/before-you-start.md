<!-- What to check and set up before the first question of a run. Read it before the first run on a set, and again when the set, the server or the repository changes. -->

# Before you start

`eval-loop`'s SKILL.md, "Before you start", in full: the seven steps to
take before the first question of a run.

1. The model package under evaluation must live in a git repository, and the
   set beside it in the SAME repository: `<repo>/<package>/` and
   `<repo>/evals/<set>/` (`skill:eval-import`, "Where the set goes";
   `examples/storefront-evals/` is a worked one). Git is the checkpoint
   mechanism; without it there is no rollback and no run can include improve.

   One repository is what stops a model edit and its answer key drifting
   apart: they move in one commit, so fixing a measure and forgetting the
   golden that depended on it stops being possible. Beside the package rather
   than inside it, for three reasons:
   - a package version's `contentHash` covers every file in it, so a set
     inside would make every golden fix a new package version;
   - a published version's files are readable by anyone who can read the
     package, goldens included;
   - nothing in Publisher can leave a folder out of what it serves.

   Version tracking does not depend on where the set lives: every run records
   the package version that answered (`packageVersion`) and, separately, the
   set it was scored on (`datasetVersion`, `datasetSha`), and each score the
   `goldenRevision` it was judged against.

   The default workdir is named by a hash of the set's PATH, so moving a set
   leaves its earlier runs in the old workdir. Set `[paths] workdir` in
   `eval.toml` before a move to keep them together.

   **Look for a set and for prior runs before you author either.** A minute of
   `find . -name cases.jsonl`, a glance at the set's workdir (`<workdir>/runs/`,
   `~/.malloy-eval/<set>-<hash>/runs/` unless `eval.toml` moves it) and at your host's
   own transcripts for this repo. A rebuilt answer key costs a working day,
   and two keys built from the same questions differ by about ten points
   (`setting-up-a-set.md`, "Reuse a set before you author one").

   **Audit the set's entity ids before the first arm.** `verify_goldens.py`
   checks that each id names something in the model; `check_findable.py` checks
   that a search of its own kind actually returns it. Both are free of model
   calls. An id that fails either scores a retrieval miss on every run, and the
   miss reads as the model's fault.

   **Commit the set before you spend money on an arm.** A findings document in
   `~/Downloads` is gone the first time somebody tidies up; the set and the
   short write-up (`RESULTS.md`, `skill:eval-report`) belong in git beside the
   model. Runs do not.

   **Runs go in the set's workdir, never inside the model package.** A run
   directory holds a `model.malloy` snapshot, and a built report is a Malloy
   package; inside the package under test, either puts that package into
   `loadErrors`. **Runs never go in git.** A run is 100 to 300 KB per case,
   mostly transcripts, and a repository that keeps them grows with every arm
   while nothing in it reads them. The default workdir,
   `~/.malloy-eval/<set>-<hash>/`, is outside git. To share runs with a team,
   export them (`eval.py export`, `sharing-runs.md`) to storage
   built for it, not to the repository.

2. The server must be up. Where your host offers retrieval tracing, turn it on
   and confirm a trace lookup answers, so a call's ranked results can be
   recovered afterwards.

   Open-source Publisher has no trace lookup, and a local run needs none:
   `running-a-run.md`, "Tracing on open-source Publisher".

3. Health-check: your host's status check until it reports serving, and inspect
   `loadErrors`. A dead database that still answers HTTP is an environment
   failure, not a model failure. Stop and fix it. Every runner refuses a
   package whose `loadErrors` entry says `stale: true` (only a latency replay
   may time one, with `--allow-stale`), and an answer run stops itself after
   four answers in a row that failed, were cut off at the turn cap, or found
   the server dead (`scripts/boxes/measure_rules.py`).

4. Load the set: scrape/import (SKILL.md, "Scrape, minimally"), or reuse an
   existing `evals/<set>/`.
   `eval.py check --set <set>` names every gap in it before anything starts.
   Never keep two live copies of one set; the set directory in the model repo
   is the single source of truth, versioned by `datasetVersion` in
   `set.json`.

5. Review goldens before you score. **Check how many cases can take a verdict
   at all**, not just how many cases there are: a golden the set stamps
   `provisional`, `invalid` or `ambiguous`, or a case with no golden, scores
   `verdict: null` and stays out of the pass rate. An imported set is
   `provisional` throughout by design (`skill:eval-import`), and the only thing
   that changes that is `verify_goldens.py --promote` after a re-derivation
   through the truth package. A run whose every key is underived goes ahead
   with a warning and decides nothing; a set of bare questions runs, because its answers are
   what keys get derived from. A verified golden with a value but no local
   artifact is not scorable until you have rows or a scalar to compare. A `criteria`
   golden is the exception: it holds no value, so its clauses are both sides. If diagnosis later marks
   `BAD-REFERENCE` or `AMBIGUOUS-REFERENCE`, follow
   `golden-side-door.md`: the golden side door, not
   improve, and not a sixth step.

6. `eval.py run` creates `<workdir>/runs/<runId>/run.json` with the attribution pins
   (`eval-answer`'s `reference/ledger-schema.md`). Every runner writes them
   through one writer (`scripts/boxes/pin_rules.py`, `write_pins`), so an
   answer run, a search check and a latency replay carry the same core: the
   set (`datasetSha`), the package version that answered (`packageVersion`),
   what the server says it served (`packageSha`, `servedRevision`), the
   served model file's bytes (`modelSha`), and the harness (`harnessVersion`).
   An answer run adds the target and its version, the model repo's commit
   (`modelGitSha`, when you pass `--model-repo`; it ends `-dirty` when the
   model's folder has uncommitted edits, so commit first), the judge version,
   rubric and prompt shas, the answerer model, its turn cap and timeout
   (`maxTurns`, `answererTimeout`), the cost cap (`maxCostUsd`), how many ran
   at once (`parallel`), and what the readiness check found (`retrievalGate`).
   Freeze those for the whole run. Raising a call budget mid-run moved mean
   outcomes on an unchanged model.

   Size the call budget (`--max-turns`) from a pilot, and never move the
   model and the measuring instrument (key, judge, answerer model, skills) in
   one step: `pinning-a-run.md` has both rules in full.

7. Generate every answerer prompt from the stored case in `cases.jsonl`.
   Never retype the question. A truncated retype is indistinguishable from a
   real question downstream.
