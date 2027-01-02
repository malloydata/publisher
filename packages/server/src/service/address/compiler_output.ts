// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What this release adds to a compiled model beside its texts and schemas, as
 * one digest in every key: the same input under another digest is compiled again.
 *
 * `compiler_output.json` states it, the same on every machine and runtime:
 *
 * - `versions`: the packages that shape the output;
 * - `patches`: our patches of them;
 * - `models`: what is saved of a few fixed texts, the facts included;
 * - `changes`: one sentence for each change of ours that `models` does not
 *   show. Sentences, not a number: two branches that both count up would merge
 *   without a conflict, and one value would stand for two outputs;
 * - `sqlFacts`: the files of ours that say what an author's SQL is, as each model's
 *   save holds it, by their hashes.
 *
 * Four more are in the key of a version alone, whose file holds its listing and the
 * plan of its stored tables, so that a change of these compiles no model again:
 *
 * - `storedTables`: what is planned of a few fixed packages;
 * - `listings`: what is listed of a few fixed packages;
 * - `sqlRules`: the files of ours that say which of an author's SQL no load may
 *   serve, by their hashes, since a version's file keeps what they said;
 * - `planChanges`: one sentence for each change of what a file of a version holds
 *   that these do not show.
 *
 * And two are in the key of a model alone that Publisher writes over stored tables
 * (`materialization/written_models.ts`), so that a change of what it writes compiles
 * no file again:
 *
 * - `written`: what is saved of those models of a few fixed packages;
 * - `writtenChanges`: one sentence for each change that `written` does not show.
 *
 * `compiler_output.spec.ts`, `compile/saves/stored_tables.spec.ts`,
 * `compile/saves/written_saves.spec.ts` and `package/version_listing.spec.ts` fail while
 * the file is out of date, and show what to write. A release that goes back to an older compiler finds its old saves.
 */

import * as path from "path";
import stated from "./compiler_output.json";
import { digest } from "./digest";

/** What goes into the keys, for what the file states. */
export function outputsOf({
   storedTables,
   listings,
   sqlRules,
   planChanges,
   written,
   writtenChanges,
   ...compiled
}: typeof stated) {
   const compilerOutput = digest([
      "publisher-compiler-output/1",
      compiled,
      ...(path.sep === "\\" ? ["windows"] : []),
   ]);
   return {
      compilerOutput,
      versionOutput: digest([
         "publisher-version-output/1",
         compilerOutput,
         { storedTables, listings, sqlRules, planChanges },
      ]),
      writtenOutput: digest([
         "publisher-written-output/1",
         compilerOutput,
         { written, writtenChanges },
      ]),
   };
}

const outputs = outputsOf(stated);

/**
 * In the key of each model. A saved model names its files by URLs that hold a drive
 * on Windows (core/compile_root.ts), so a server root that Windows and another
 * system use in turn holds saves of its own for each.
 */
export const COMPILER_OUTPUT = outputs.compilerOutput;

/** In the key of each version. */
export const VERSION_OUTPUT = outputs.versionOutput;

/** What judged an author's SQL in 0.32.3 to 0.32.7. */
const EARLIER_SQL_RULES: (typeof stated)["sqlRules"] = {
   ...stated.sqlRules,
   "duckdb/duckdb_introspection.ts":
      "a569130d6a640ce0cbef815b17ff25f9d7f8fd0b5bc1e964f8a399729d5a338f",
   "duckdb/duckdb_lockdown.ts":
      "f3124a4e73d8d821ed2529f542cec54c4575ceb2edc7c52e7203afbca84ab6ef",
};

/**
 * What earlier releases state where this file differs from theirs in nothing that is in
 * a model's key: the plan of stored tables of 0.32.3 to 0.32.5, and that of 0.32.6 and
 * 0.32.7, with their listings and what judged an author's SQL then, which each start
 * judges again. None before: the key of a model file changed after 0.32.2 (`changes`), so
 * the models of those releases are made again.
 */
const EARLIER: readonly Pick<
   typeof stated,
   "storedTables" | "listings" | "planChanges" | "sqlRules"
>[] = [
   {
      storedTables:
         "bc3d8792f6fc0da08184b9742e679e985f477abbd386ac8299d2fd7c1027d071",
      listings:
         "982c54b8e99214b5f235bc5d37d310ce0a6c7dda63994445335490cb2fee47e8",
      planChanges: [],
      sqlRules: EARLIER_SQL_RULES,
   },
   {
      storedTables:
         "d957b5a7c9ad574fdbf6d36a93cf41548f6bf1022969f09ef747a027706ca8cc",
      listings:
         "982c54b8e99214b5f235bc5d37d310ce0a6c7dda63994445335490cb2fee47e8",
      planChanges: [],
      sqlRules: EARLIER_SQL_RULES,
   },
];

/** The plan of stored tables that this file stated when {@link EARLIER} was written. */
const STORED_TABLES_OVER_EARLIER =
   "d957b5a7c9ad574fdbf6d36a93cf41548f6bf1022969f09ef747a027706ca8cc";

/**
 * What a binding's row can hold where its models over stored tables are still good: this
 * release's {@link VERSION_OUTPUT}, and those of {@link EARLIER}. Made from what the file
 * states now, so a change of what is in a model's key takes the earlier ones out, since
 * their rows then hold another value, and one of the plan of stored tables does by name.
 */
export const outputsOfGoodModels = (now: typeof stated): ReadonlySet<string> =>
   new Set([
      outputsOf(now).versionOutput,
      ...(now.storedTables === STORED_TABLES_OVER_EARLIER ? EARLIER : []).map(
         (earlier) => outputsOf({ ...now, ...earlier }).versionOutput,
      ),
   ]);

/** In the key of each model that Publisher writes over stored tables. */
export const WRITTEN_OUTPUT = outputs.writtenOutput;
