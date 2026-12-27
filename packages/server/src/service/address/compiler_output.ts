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
 *   without a conflict, and one value would stand for two outputs.
 *
 * Three more are in the key of a version alone, whose file holds its listing and the
 * plan of its stored tables, so that a change of these compiles no model again:
 *
 * - `storedTables`: what is planned of a few fixed packages;
 * - `listings`: what is listed of a few fixed packages;
 * - `planChanges`: one sentence for each change of what a file of a version holds
 *   that the two do not show.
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

const {
   storedTables,
   listings,
   planChanges,
   written,
   writtenChanges,
   ...compiled
} = stated;

/**
 * In the key of each model. A saved model names its files by URLs that hold a drive
 * on Windows (core/compile_root.ts), so a server root that Windows and another
 * system use in turn holds saves of its own for each.
 */
export const COMPILER_OUTPUT = digest([
   "publisher-compiler-output/1",
   compiled,
   ...(path.sep === "\\" ? ["windows"] : []),
]);

/** In the key of each version. */
export const VERSION_OUTPUT = digest([
   "publisher-version-output/1",
   COMPILER_OUTPUT,
   { storedTables, listings, planChanges },
]);

/** In the key of each model that Publisher writes over stored tables. */
export const WRITTEN_OUTPUT = digest([
   "publisher-written-output/1",
   COMPILER_OUTPUT,
   { written, writtenChanges },
]);
