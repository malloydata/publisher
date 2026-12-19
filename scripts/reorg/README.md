<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# The server reorganisation, as a script

Issue [#2789](https://github.com/malloydata/publisher/issues/2789): the file moves held during 0.28.0,
run in one push in a quiet window after 0.28.0 ships and the 0.28.x patches merge. The moves are
generated, not hand-merged, so a rebase re-runs this script on the `main` of the day.

## What it moves

`moves.json` is the move map of record, from the server structure plan accepted on 2026-12-18 (all
seven decisions: `Model` to `service/package/model.ts`, declared public files plus a lint rather than
barrels, `service/server_root/`, `dialects/` to `service/connections/types/`, `package_load/` to
`service/package/load/`, the export rule tree-wide, and materialization's moves as one batch). Paths
are relative to `packages/server/src`.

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
after; the script prints each one it places this way (`auto-placed:`) for a person to confirm.

## Running it

From a clean checkout of the branch the reorg goes on, with dependencies installed (prettier
formats what the rewrite touches):

```bash
node scripts/reorg/reorg.mjs plan                 # what moves; drift against the map
node scripts/reorg/reorg.mjs apply --commit       # one signed-off commit per phase, then R21
node scripts/reorg/reorg.mjs check                # exits 1 on anything left pointing at an old path
```

`--phase M1,M2` limits `plan` and `apply` to some phases (R21 installs with M4). `--root <dir>` runs
against another checkout. `--trailer "<Key: value>"` adds a trailer after the sign-off. `apply`
refuses a dirty tree. `plan` reports `drift:` for a map row whose file is gone, `collision:` for a
destination that already exists, and `unmapped:` for a file that stays loose at the top of
`service/`: each is a decision for the person running it, not something the script guesses.

`apply`, per phase, runs `git mv` and then re-resolves every reference to a moved file:

- relative specifiers in code: imports, re-exports, `import()`, `require`, `mock.module`, and
  `path.join(__dirname, …)`;
- relative links in markdown;
- `src/…`, `server/src/…` and `packages/server/src/…` paths in any tracked text file: workflows,
  docs, `.coderabbit` rules, `build.ts`, ESLint ignores, `tests/shard-timings.json`. A glob over a
  moved directory follows it;
- src-relative module ids: every id in the lint configs and allowlists (`eslint.config.mjs`,
  `materialization_allowlists.mjs`, `module_state_allowlist.mjs`), and multi-segment ids
  (`"service/dialects/sql/port.ts"`, `"x.ts#name"`) in other server code, the path-keyed specs;
- a run of one-line list entries that was sorted stays sorted.

History is not re-pointed: `CHANGELOG.md`, `RELEASE_NOTES.md`, `docs/releases/` and the upgrade guides
keep the paths they were written with.

After M4 it installs `module_public.mjs`, each module's public files (decision D5), and its lint
rule R21 into `eslint.config.mjs`'s import-direction rules, then seeds R21's ratchet with the outside
imports of a module's internals that stand at that moment, read by ESLint itself.

## What it does not do

The plan's edge cuts and file splits (section 3.2, 4.2) change code, not paths, and are hand-written
PRs. So are the guard edits a move needs that are not a path: the import-direction fixtures, R15's
admitted leaves, R9's and R16's module patterns, the directory-cycle pin, the READMEs that list
their modules, and the ratchet exemptions (`RATCHET_DIALECT_LITERALS`). `check` finds stale paths;
the specs (`import_direction`, `import_cycles`, `layer_rules`) find the rest.
