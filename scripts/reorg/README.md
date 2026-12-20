<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# The server reorganisation, as a script

Issue [#2789](https://github.com/malloydata/publisher/issues/2789): the file moves held during 0.28.0,
run in one push in a quiet window after 0.28.0 ships and the 0.28.x patches merge. The moves are
generated, not hand-merged, so a rebase re-runs this script on the `main` of the day.

## What it moves

`moves.json` is the move map of record, from the server structure plan accepted on 2026-12-18,
[docs/design/server-structure.md](../../docs/design/server-structure.md) (all
seven decisions: `Model` to `service/package/model.ts`, declared public files plus a lint rather than
barrels, `service/server_root/`, `dialects/` to `service/connections/types/`, `package_load/` to
`service/package/load/`, the export rule tree-wide, and materialization's moves as one batch). Paths
are relative to `packages/server/src`. `mapping.tsv` is the plan's mapping it was generated from,
with the rows added on 2026-12-19 for the 22 files written after the plan was measured (marked
`"added"` in `moves.json`: `azure_paths` to `connections/`, `stored_address_files` and
`stored_address_port` to `package/`, the sync service, schemas and names to a new
`service/syncs/`, and their specs by the plan's spec rule).

- `dirMoves`: whole directories (`package_load/`, `service/binding/`, `service/governance/ir/`,
  `service/dialects/`, `service/dialects/sql/`). A file added there later follows its directory.
- `files`: every other production file, fixture and spec, each with its phase:
  - M1, the edge: `boot/`, `routes/`, the settings and deprecation moves, leaf moves.
  - M2, the aggregates and the request path: `server_root/`, `environment/`, `package/` (with
    `Model` and `load/`), `compile/`, `query/`, `governance/`, `admin/`.
  - M3, the model layer and core: `core/`, `core/annotations/`, `model/`, `model/ir/`, `reports/`.
  - M4, connections: `connections/`, `connections/types/`, `duckdb/`, `run/sql/`, the extract
    grammars and the staged read.

A spec the map does not know (added since the map was measured) goes with the file it is named
after; the script prints each one it places this way (`auto-placed:`) for a person to confirm. A
data file named after a moved file (`x.golden.json` beside `x.spec.ts`) and its bun snapshot go
with it.

## Running it

From a clean checkout of the branch the reorg goes on, with dependencies installed (prettier
formats what the rewrite touches):

```bash
node scripts/reorg/reorg.mjs plan                 # what moves; drift against the map
node scripts/reorg/reorg.mjs apply --commit       # one signed-off commit per phase, then R21
node scripts/reorg/reorg.mjs check                # exits 1 on anything left pointing at an old path
```

One commit per phase, not per directory as the plan's §6 had it (decided 2026-12-19).
`--phase M1,M2` limits `plan` and `apply` to some phases (R21 installs with M4). `--root <dir>` runs
against another checkout. `--trailer "<Key: value>"` adds a trailer after the sign-off. `apply`
refuses a dirty tree. `plan` reports `drift:` for a map row whose file is gone, `collision:` for a
destination that already exists, and `unmapped:` for a file that stays loose at the top of
`service/`: each is a decision for the person running it, not something the script guesses.

`apply`, per phase, runs `git mv` and then re-resolves every reference to a moved file:

- relative specifiers in code: imports, re-exports, `import()`, `require`, `mock.module`, and
  here-relative joins (`path.join(__dirname | import.meta.dir |
dirname(fileURLToPath(import.meta.url)), …)`), each re-resolved once;
- paths built from segments (`path.join(SERVER_DIR, "src", "server.ts")`), and a moved file's id
  in a regular expression (`/^service\/model_serving\.ts$/`) or a `file.ts:name` / `file.ts#name`
  key;
- relative links in markdown;
- `src/…`, `server/src/…` and `packages/server/src/…` paths in any tracked text file: workflows,
  docs, `.coderabbit` rules, `build.ts`, ESLint ignores, `tests/shard-timings.json`. A glob over a
  moved directory follows it;
- src-relative module ids: every id in the lint configs and allowlists (`eslint.config.mjs`,
  `materialization_allowlists.mjs`, `module_state_allowlist.mjs`), and multi-segment ids
  (`"service/dialects/sql/port.ts"`, `"x.ts#name"`) in other server code, the path-keyed specs;
- a run of one-line list entries in server code that was sorted stays sorted.

It prints `glob narrowed:` for each glob (a CI path filter, a review rule) that no longer covers a
file it covered before the phase: the rewrite follows a glob's prefix, and a file that left for
another directory has to be listed by hand. The two lint-fixture specs (`import_direction`,
`malloy_lexer_ratchet`) are not rewritten: their paths are synthetic. Prettier formats what changed
under `packages/server` only.

History is not re-pointed: `CHANGELOG.md`, `RELEASE_NOTES.md`, the release plans in `docs/plans/`, the upgrade guides
and the design record `docs/design/server-structure.md` keep the paths they were written with.

With M1 it applies the guard edits the moves need that are not paths (the plan's A1): R15 admits
`service/locks/`, `deprecations/` and the hash primitives (`service/address/digest`), and its
fixtures say so. Each is anchored and refuses a tree it does not recognise.

After M4 it installs `module_public.mjs`, each module's public files (decision D5), and its lint
rule R21 into `eslint.config.mjs`'s import-direction rules, then seeds R21's ratchet
(`MODULE_PUBLIC_ALLOWLIST`, its own, so it never excuses another rule) with the outside imports of a
module's internals that stand at that moment, read by ESLint itself. `src/module_public.spec.ts`
(installed with it) fails on a stale entry, so the list only shrinks. A re-run finds R21 installed
and leaves its ratchet alone; if the first run installed it but seeding failed, seed it by hand. `import_direction.spec.ts` needs a hand edit to know R21's list is
separate.

## What it does not do

The plan's edge cuts and file splits (section 3.2, 4.2) change code, not paths, and are hand-written
PRs. So are the other guard edits a move needs that are not a path: the import-direction fixtures,
R9's and R16's module patterns, the directory-cycle pin, the READMEs that list
their modules, and the ratchet exemptions (`RATCHET_DIALECT_LITERALS`). `check` finds stale paths;
the specs (`import_direction`, `import_cycles`, `layer_rules`) find the rest.
