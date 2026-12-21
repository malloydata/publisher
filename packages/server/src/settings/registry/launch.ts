// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { setting } from "../setting";
import { boolean, integer, list, oneOf, string } from "../types";

/** The configuration design's "Launch settings" table: none has a file key. */
export const launch = [
   setting({
      key: "root",
      type: string(),
      default: ".",
      kind: "launch",
      description:
         "Directory served from, resolved against the working directory.",
      notes: "Where Publisher keeps its own storage (`publisher_data/`, `publisher.db`), and where it looks for `publisher.config.json` when `--config` is not passed.",
      defaultText: "`.` (cwd)",
      aliases: { env: ["SERVER_ROOT"], flags: ["--server_root"] },
   }),
   setting({
      key: "config",
      type: string(),
      kind: "launch",
      description:
         "Path to publisher.config.json; default: the one in the server root.",
      notes: "Path to the `publisher.config.json` to read, instead of the one in the server root. A path that does not exist is reported at startup, and the server starts with no environments.",
      aliases: { env: ["PUBLISHER_CONFIG_PATH"], flags: ["--config"] },
   }),
   setting({
      key: "useBundledDefault",
      type: boolean(),
      default: (resolving) =>
         !resolving.isSet("root") &&
         !resolving.isSet("config") &&
         resolving.env("NODE_ENV") !== "test",
      kind: "launch",
      description:
         "Serve the bundled sample config when the server root has none; on when neither {root} nor {config} is given.",
      notes: "Set to `true` to fall back to the sample config bundled inside the installed package when neither `--config` is passed nor a `publisher.config.json` exists at the server root. The server sets this itself on a zero-flag start (so a bare `npx @malloy-publisher/server` boots the samples); passing `--config` or `--root` leaves it unset. Because the bundled config lives inside the install, relative package locations resolve against the server root in this mode rather than the config's directory.",
      defaultText: "on unless `root` or `config` is given; never in tests",
      aliases: {
         env: ["PUBLISHER_USE_BUNDLED_DEFAULT"],
         today: { reads: "exactly-true" },
      },
   }),
   setting({
      key: "initializeStorage",
      type: boolean(),
      default: false,
      kind: "launch",
      description: "Wipe persisted storage and re-sync it from the config.",
      notes: "Set to `true` (or pass `--init`) to **wipe persisted storage** (`publisher_data/`) and re-sync it from the config on boot. A first boot with empty storage loads the config automatically, so you only need this to reset state or pick up config changes. The search index (stored value reads, embeddings and LLM output) is kept, since each entry is reused only while what it was built from is unchanged; the rows of a package the config no longer lists are deleted. Also exposed as the `start:init` / `start:dev:init` scripts.",
      shortFlags: ["--init"],
      aliases: {
         env: ["INITIALIZE_STORAGE"],
         today: { reads: "exactly-true" },
      },
   }),
   setting({
      key: "check",
      type: boolean(),
      default: false,
      kind: "launch",
      description:
         "Load and compile every package the config names, print each problem, and exit: 0 clean, 1 problems found, 2 could not check. Binds no port.",
      notes: "For CI. Reads the config as written (the `--config` file, or `publisher.config.json` in the server root; never the bundled samples and never stored state), loads every package it names into a temporary server root it deletes afterwards, prints one line per problem to stdout (`<file>:<line>:<col>: error: <message> [<env>/<package>]`), then `PUBLISHER_CHECK_OK`, `PUBLISHER_CHECK_FAILED` or `PUBLISHER_CHECK_ERROR` to stderr. Exits `0` when everything loaded, `1` when anything did not, and `2` when it could not check (no config, a config or setting that does not parse, storage that would not open). Binds no port, writes nothing to the server root, and writes no `.mcp.json`. See [Check mode](#check-mode-for-ci).",
   }),
   setting({
      key: "checkFailOnWarnings",
      type: boolean(),
      default: false,
      kind: "launch",
      description:
         "With {check}, also exit 1 when a package that loaded reports a warning.",
      notes: "With `check`, also fail (exit `1`) when a package that loaded carries a `warn`-severity entry in its `warnings` (a render tag the renderer cannot apply, a refused `#@ persist`, a report that does not resolve, and the like). Off, those are printed as `warning:` lines and counted, and do not fail the check. A finding with severity `error` fails the check either way. Has no effect without `check`.",
   }),
   setting({
      key: "checkTests",
      type: boolean(),
      default: false,
      kind: "launch",
      description:
         "With {check}, also run every package's #(test) notes, on fixture connections by default; exit 1 when an error-severity test fails.",
      notes: "For CI. Loads each package with its test files (`*.test.malloy`, `tests/`), which a normal load skips, and runs its tests ([Testing](testing.md)). Under `checkTestsOn=fixtures` (the default) every connection the config names is replaced by an in-process DuckDB connection of the same name, loaded from the package's `tests/fixtures/<set>/` files, so the run needs no credentials and no warehouse. Prints one finding per test that did not pass, with its diff, then a `PUBLISHER_TESTS` summary line and the check's own summary. An `error`-severity test that fails, is not run, or passes while marked `xfail` fails the check (exit `1`); a `warn` test is printed and counted. Has no effect without `check`.",
   }),
   setting({
      key: "checkTestsOn",
      type: oneOf(["fixtures", "data"]),
      default: "fixtures",
      kind: "launch",
      description:
         "With {checkTests}: fixtures (hermetic, the default) or data (the config's real connections).",
      notes: '`fixtures` runs the tests whose `on=` is `"fixtures"` or `"both"` (a named query\'s default) against fixture connections. `data` runs those whose `on=` is `"data"` or `"both"` (a field\'s or a source\'s default) against the connections the config names, with their credentials. A data run prints counts, never row values.',
   }),
   setting({
      key: "checkTestsSelect",
      type: list(),
      default: [],
      kind: "launch",
      description:
         "With {checkTests}: run only the tests matching one of these (a name glob, tag:<t>, path:<file>, or source:<s>).",
      notes: "Repeat the flag or use a comma-separated list; a test matching any one runs. A bare value matches a test's name, with `*` as a wildcard (`orders.*`). `tag:nightly` matches a test whose `tags=` lists it, `path:models/orders.malloy` a test written in that file, `source:orders` a test on that source or its fields.",
   }),
   setting({
      key: "checkTestsSeed",
      type: integer({ min: 1 }),
      kind: "launch",
      description:
         "With {checkTests}: the seed of the shuffled order tests run in, a positive integer; unset, a fresh one, printed.",
      notes: "Tests run in a shuffled order, so a test that depends on another's run order fails. Every run prints its seed; pass it back to replay that order exactly.",
   }),
   setting({
      key: "checkTestsUpdate",
      type: boolean(),
      default: false,
      kind: "launch",
      description:
         "With {checkTests}: write each differing or missing expect.file golden as <file>.new for review. Refused under CI.",
      notes: "Never overwrites a golden file: it writes `<file>.new` beside each one that differs or is missing, for a person to review and rename. Refused when `CI` is set, where a leftover `.new` file fails the run, so an expectation is never accepted by the run that checks it.",
   }),
   setting({
      key: "checkTestsJunit",
      type: string(),
      kind: "launch",
      description:
         "With {checkTests}: also write the results as JUnit XML to this path.",
      notes: "One test case per test and per case of a `cases=` test, grouped by package; `skip` and `xfail` are reported as skipped. For CI systems that read JUnit.",
   }),
   setting({
      key: "checkTestsJson",
      type: string(),
      kind: "launch",
      description:
         "With {checkTests}: also write the result records as JSON to this path.",
      notes: "The CLI's own document, not the check format's: a `run` (its id, `on`, seed, duration, `passed` and counts), one record per test (its name, subject, kind, status, reason, severity, failure count, threshold, expected and actual values, description, audience, run_as, duration and the fields a failure affects) and the run's problems. Never row values. A server's `GET …/test-results` serves its own records, which differ.",
   }),
   setting({
      key: "checkTestsShard",
      type: string(),
      kind: "launch",
      description:
         "With {checkTests}: run one slice of the selected tests, written i/n (the i-th of n, from 1).",
      notes: "Each test lands in a slice by its content address, so it lands in the same slice on every machine while it is unchanged. Run `1/4` to `4/4` on four machines to run every test once.",
   }),
   setting({
      key: "checkTestsMutate",
      type: integer({ min: 0 }),
      default: 0,
      kind: "launch",
      description:
         "With {checkTests}: after a passing fixture run, plant up to this many small bugs in the models, one at a time, and report each one no test caught.",
      notes: "Mutation testing: tests of the tests. Each mutant changes one thing (a comparison, `and` for `or`, a dropped `where:`, `sum` for `max`, `lower` for `upper`, a deleted `#(authorize)` or `#(access_filter)`) in a copy of the package, and the fixture tests run against it. A mutant no test fails survived: the tests would not notice that bug. Chosen by the run's seed. Reports only; the exit code is the tests' own.",
   }),
   setting({
      key: "checkTestsState",
      type: string(),
      kind: "launch",
      description:
         "With {checkTests}: the file a run reads and writes each test's content address and outcome in, for the selectors changed and last-failed.",
      notes: "Unset, a file under the system's temporary directory named for the config, so `last-failed` works locally with no setup. In CI, point it at a path your cache restores from the base branch's last green run, so `--check-tests-select changed` runs only the tests a change reaches.",
   }),
   setting({
      key: "watchEnvironments",
      type: list(),
      default: [],
      kind: "launch",
      description:
         "Environments whose local packages are served from their source directories for live reload; only the first auto-reloads.",
      notes: "Dev only. Serve the named environment's local-dir packages from their source directories, where they are (nothing is linked or copied under publisher_data/), and watch them, so edits to your source recompile that package and live-reload any open pages. Takes effect on any boot, with no --init. Repeat the flag or use a comma-separated list to serve several in place; only the first one auto-reloads. Leave unset in production, where packages are copied and stay decoupled from their source.",
      shortFlags: ["--watch-env"],
      aliases: { env: ["PUBLISHER_WATCH"] },
   }),
];
