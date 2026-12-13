<!-- What to check and set up before the first question of a run. Read it before the first run on a set, and again when the set, the server or the repository changes. -->

# Before you start

The seven steps to take before the first question of a run.

1. **One git repository holds the model and the set.** The package lives at
   `<repo>/<package>/` and the set beside it, in a folder of its own such as
   `<repo>/evals/<set>/` (`skill:eval-import`, "Where the set goes"). A
   worked one: the package `examples/storefront/` and its set
   `examples/storefront-evals/storefront-tour/`. Git is the checkpoint, so a model edit and the golden that
   depends on it move in one commit. The set sits beside the package, not
   inside it: a package version's `contentHash` covers every file in it, a
   published version's files are readable by anyone who can read the package,
   and Publisher cannot leave a folder out of what it serves.
   - **Look for a set and prior runs before you author either**: `find . -name
     cases.jsonl`, the set's workdir (`<workdir>/runs/`, by default
     `~/.malloy-eval/<set>-<hash>/runs/`), and your host's transcripts for
     this repo (`setting-up-a-set.md`, "Reuse a set before you author one").
   - **Commit the set before you spend money on a run.** The set and the short
     write-up (`RESULTS.md`, `skill:eval-report`) belong in git beside the
     model.
   - **Runs go in the set's workdir, never in the model package and never in
     git.** A run folder holds a `model.malloy` snapshot that would put the
     package into `loadErrors`, and runs are large. The default workdir is
     named by a hash of the set's path, so set `[paths] workdir` in
     `eval.toml` before moving a set. To share runs, export them
     (`eval.py export`, `sharing-runs.md`).
2. **The server must be up.** Where your host offers retrieval tracing, turn
   it on and confirm a trace lookup answers. Open-source Publisher has none and
   a local run needs none (`running-a-run.md`, "Tracing on open-source
   Publisher").
3. **Health-check.** Poll your host's status check until it reports serving,
   and read `loadErrors`: a dead database that still answers HTTP is an
   environment failure, not a model failure. What every runner refuses, and
   when the server is ready, is `pinning-a-run.md`.
4. **Load the set**: import it (`skill:eval-import`) or reuse an existing
   set folder. `eval.py check --set <set>` names every gap before anything
   starts. Keep one live copy of a set, versioned by `datasetVersion` in
   `set.json`.
   - **Audit the set's entity ids before the first run.** `verify_goldens.py`
     checks that each id names something in the model, and `check_findable.py`
     that a search of its own kind returns it. An id that fails either scores a
     retrieval miss on every run.
5. **Count how many cases can take a verdict**, not just how many there are.
   Only some golden statuses are scored (`set-states.md`); a case with any
   other, or no golden, scores `verdict: null`. An imported set is
   `provisional` throughout until `verify_goldens.py --promote`. A run whose
   every golden is underived goes ahead with a warning and decides nothing (a
   set of bare questions runs, because its answers are what goldens get
   derived from). A `criteria` golden holds no value: its clauses are both
   sides. A golden diagnosis marks `BAD-GOLDEN` or `AMBIGUOUS-GOLDEN` goes to
   repair (`repair-agent.md`, or `golden-side-door.md` for a set kept as
   files), never to improve.
6. **Freeze the pins.** `eval.py run` writes them to
   `<workdir>/runs/<runId>/run.json` (`pinning-a-run.md`). Pass
   `--model-repo` so the model's commit is pinned (`modelGitSha`, ending
   `-dirty` when the model folder has uncommitted edits: commit first). Size
   the call budget from a pilot, and never move the model and the instrument
   in one step (`pinning-a-run.md`).
7. **Generate every answerer prompt from the stored case** in `cases.jsonl`.
   Never retype a question.
