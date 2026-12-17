// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a test run and a build read of one compiled model's tests, in one
 * walk of its IR: the tests its notes declare, its generated join tests, and
 * the facts a run needs about the model (which named queries order their
 * rows, what a failure on each subject affects, its `#(secure)` givens, the
 * source each named query runs over, and what it exports).
 *
 * The package load worker reads this as it compiles each model
 * (`SerializedModel.testInventory`), so a server run and a build gate read
 * plain data and never walk a model on the serving thread. A model loaded
 * without the worker (a unit test's) reads it on first use (Model.testInventory).
 */

import type { ModelDef } from "@malloydata/malloy";
import { authoredNotes } from "../annotation_near_miss";
import { publisherRouteOf } from "../annotation_reader";
import { affectsReader } from "./affects";
import { joinIntegrityTests } from "./join_integrity";
import { readTestNotes } from "./test_discovery";
import type { TestDeclaration } from "./test_note";

export interface ModelTestInventory {
   /** The tests the model's own notes declare (never an inherited note's). */
   written: TestDeclaration[];
   /** The generated join-integrity tests of its exported sources (T5). */
   joins: TestDeclaration[];
   /** The named queries that write their own `order_by:`. */
   ordered: string[];
   /** What a failure on each tested subject affects, as `[subject, affected]`. */
   affects: [string, string[]][];
   /** The model's `#(secure)` givens. */
   secureGivens: string[];
   /** The source each named query runs over, as `[query, source]`. */
   querySources: [string, string][];
   /** The sources and named queries the model exports (coverage, T4). */
   exported: { sources: string[]; queries: string[] };
}

type Contents = Record<
   string,
   {
      type?: string;
      fields?: unknown;
      structRef?: string | { as?: string; name?: string };
      pipeline?: { orderBy?: unknown[]; defaultOrderBy?: boolean }[];
   }
>;

/** One walk of `modelDef` for everything a run and a build read of its tests. */
export function modelTestInventory(modelDef: ModelDef): ModelTestInventory {
   const written = readTestNotes(authoredNotes(modelDef)).tests;
   const joins = joinIntegrityTests(modelDef);
   const contents = (modelDef.contents ?? {}) as Contents;

   const ordered: string[] = [];
   const querySources: [string, string][] = [];
   for (const [name, entry] of Object.entries(contents)) {
      if (entry?.type !== "query") continue;
      const last = entry.pipeline?.[entry.pipeline.length - 1];
      if (
         last &&
         Array.isArray(last.orderBy) &&
         last.orderBy.length > 0 &&
         !last.defaultOrderBy
      ) {
         ordered.push(name);
      }
      const ref = entry.structRef;
      const over = typeof ref === "string" ? ref : (ref?.as ?? ref?.name);
      if (over !== undefined) querySources.push([name, over]);
   }

   const affectsOf = affectsReader(modelDef);
   const subjects = new Set([...written, ...joins].map((t) => t.subject));
   const affects: [string, string[]][] = [...subjects].map((s) => [
      s,
      affectsOf(s),
   ]);

   const secureGivens: string[] = [];
   for (const given of Object.values(modelDef.givens ?? {})) {
      const a = given.annotations as
         | { notes?: { text: string }[]; blockNotes?: { text: string }[] }
         | undefined;
      const notes = [...(a?.notes ?? []), ...(a?.blockNotes ?? [])];
      // The route as the registry reads it, never a match in another note's text.
      if (
         notes.some((n) => publisherRouteOf(n.text.trimStart()) === "secure")
      ) {
         secureGivens.push(given.name);
      }
   }

   const sources: string[] = [];
   const queries: string[] = [];
   for (const name of modelDef.exports ?? []) {
      const entry = contents[name];
      if (entry?.type === "query") queries.push(name);
      else if (Array.isArray(entry?.fields)) sources.push(name);
   }

   return {
      written,
      joins,
      ordered,
      affects,
      secureGivens,
      querySources,
      exported: { sources, queries },
   };
}
