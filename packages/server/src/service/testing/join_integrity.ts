// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Generated join-integrity tests (T5): every `join_one` a model declares is
 * a promise that each row of its source meets at most one row of the joined
 * source. When the joined key repeats, the join fans out: a row is read
 * twice, and every measure read through the join counts it twice, with
 * nothing in the answer to say so. The runner writes one test per
 * `join_one`, named `<source>.<join>.join_one` and tagged `generated`, and
 * runs it on fixtures and on data like a written test.
 *
 * A source that extends another carries its joins; each join is tested
 * once, on the first source that declares it. `publisher.json`
 * `tests.joins: false` turns them off; an override changes one by name.
 */

import type { ModelDef } from "@malloydata/malloy";
import { parseSourceID } from "../core/source_identity";
import type { TestDeclaration } from "./test_note";

interface JoinField {
   join?: string;
   as?: string;
   name?: string;
   primaryKey?: string;
   location?: TestDeclaration["at"];
   fields?: JoinField[];
   type?: string;
   sourceID?: string;
}

interface SourceEntry {
   type?: string;
   as?: string;
   name?: string;
   fields?: JoinField[];
   /** Its `where:` filters, its own and those it inherits. */
   filterList?: unknown[];
}

/** A field of the joined source to select through the join: its key, else its first column. */
function fieldThrough(join: JoinField): string | undefined {
   if (join.primaryKey) return join.primaryKey;
   const first = (join.fields ?? []).find(
      (f) => f.join === undefined && typeof (f.as ?? f.name) === "string",
   );
   return first ? (first.as ?? first.name) : undefined;
}

/** The generated join-integrity tests of one model's sources. */
export function joinIntegrityTests(modelDef: ModelDef): TestDeclaration[] {
   const tests: TestDeclaration[] = [];
   const seen = new Set<string>();
   const contents = modelDef.contents as Record<string, SourceEntry>;
   for (const [sourceName, entry] of Object.entries(contents)) {
      // A source: a named struct with fields (a query or a function is not).
      if (!entry || !Array.isArray(entry.fields) || entry.type === "query")
         continue;
      if (!(modelDef.exports ?? []).includes(sourceName)) continue;
      for (const join of entry.fields) {
         if (join.join !== "one") continue;
         const joinName = join.as ?? join.name;
         const field = fieldThrough(join);
         if (!joinName || !field) continue;
         // One test per declaration and row set: an extension reuses its
         // base's join location, and is checked on its own when its filters
         // narrow it to other rows (`governed is orders extend {}` is not).
         const declared = join.location
            ? JSON.stringify([join.location, entry.filterList ?? []])
            : `${sourceName}.${joinName}`;
         if (seen.has(declared)) continue;
         seen.add(declared);
         // The joined source as the model names it, not its table.
         const target =
            parseSourceID(join.sourceID)?.name ?? join.name ?? joinName;
         tests.push({
            name: `${sourceName}.${joinName}.join_one`,
            subject: sourceName,
            placement: "source",
            check: {
               kind: "field",
               check: { kind: "join_fanout", join: joinName, field, target },
            },
            on: "both",
            onWritten: false,
            severity: "error",
            maxFailures: 0,
            limit: 10,
            tags: ["generated"],
            description: `Each ${sourceName} row meets at most one ${target} row through ${joinName}; a repeated key would count rows twice`,
            audience: "readers",
            audienceWritten: false,
            runAs: "system",
            runAsWritten: false,
            setup: { givens: {}, fixtureRows: [], tolerance: {} },
            ...(join.location ? { at: join.location } : {}),
         });
      }
   }
   return tests;
}
