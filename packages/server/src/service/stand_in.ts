// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The stand-in of a version a load refused parts of (docs/package-versions.md,
 * "Refused parts"): its own files, each table the load found gone or changed
 * read instead as a typed stub of the schema its accepted publish recorded
 * (`conn.virtual('…')::T`), so Malloy compiles a query against it exactly as
 * it would the healthy version, with every compile, import, given and gate
 * answer the healthy version gives. Only a query whose plan reads a stub is
 * refused, when it would run. Internal: the experiment that lets a file name
 * a virtual source is turned on in the stand-in's own text only, never an
 * author's.
 */
import type { ColumnRecord } from "./column_record";
import { lexAll } from "./malloy_lexer_core";
import { topLevelStatements } from "./refusal_text";

/** The Malloy types a stub column may have; any other makes its table unstubbable. */
const STUB_TYPES = new Set([
   "string",
   "number",
   "boolean",
   "date",
   "timestamp",
   "timestamptz",
]);

/** The table name a stub reads, which no warehouse holds: its SQL names the stub. */
export const STUB_TABLE_PREFIX = "__publisher_refused_stub_";

export interface StandInPlan {
   /** Each file's text with its stubbed tables replaced, by package-relative path. */
   rewrites: { modelPath: string; source: string }[];
   /** `connection -> stub name -> sentinel table` for the stand-in's runtime. */
   virtualMap: Record<string, Record<string, string>>;
   /** Each sentinel table, to the `connection:table` it stands in for. */
   stubs: Map<string, string>;
   /** The tables to stub that could not be (no recorded schema, or a nested column). */
   unstubbed: string[];
}

/**
 * The stand-in of `files` (package-relative path to text) with each of
 * `tables` (`connection:table`, as the column record keys them) read as a
 * stub of its recorded schema.
 */
export function standInPlan(
   files: ReadonlyMap<string, string>,
   record: ColumnRecord | undefined,
   tables: ReadonlySet<string>,
): StandInPlan {
   const plan: StandInPlan = {
      rewrites: [],
      virtualMap: {},
      stubs: new Map(),
      unstubbed: [],
   };
   // One stub per table, its type declared in each file that reads it.
   const stubOf = new Map<
      string,
      { connection: string; name: string; typeName: string; fields: string }
   >();
   for (const table of tables) {
      const columns = record?.types[table];
      if (
         !columns ||
         Object.values(columns).some((type) => !STUB_TYPES.has(type))
      ) {
         plan.unstubbed.push(table);
         continue;
      }
      const n = stubOf.size;
      const [connection] = table.split(":");
      const name = `__refused_${n}`;
      const sentinel = `${STUB_TABLE_PREFIX}${n}`;
      stubOf.set(table, {
         connection,
         name,
         typeName: `__refused_type_${n}`,
         fields: Object.entries(columns)
            .map(
               ([column, type]) => `\`${column.replace(/`/g, "")}\` :: ${type}`,
            )
            .join(", "),
      });
      (plan.virtualMap[connection] ??= {})[name] = sentinel;
      plan.stubs.set(sentinel, table);
   }
   if (stubOf.size === 0) return plan;
   for (const [modelPath, text] of files) {
      const tokens = lexAll(text);
      if (!tokens) continue;
      const edits: { from: number; to: number; text: string }[] = [];
      for (let i = 0; i + 5 < tokens.length; i++) {
         const [conn, dot, method, open, quoted, close] = tokens.slice(
            i,
            i + 6,
         );
         if (
            conn.kind !== "word" ||
            dot.text !== "." ||
            method.text !== "table" ||
            open.text !== "(" ||
            !/^["'`]/.test(quoted.text) ||
            close.text !== ")"
         ) {
            continue;
         }
         const path = quoted.text.slice(1, -1);
         const table = [`${conn.text}:${path}`, `${conn.text}:'${path}'`].find(
            (key) => stubOf.has(key),
         );
         if (!table) continue;
         const stub = stubOf.get(table)!;
         edits.push({
            from: conn.start,
            to: close.end,
            text: `${conn.text}.virtual('${stub.name}')::${stub.typeName}`,
         });
      }
      if (edits.length === 0) continue;
      // Each stub's type, declared just before the first statement that
      // reads it (before its notes, so they keep tagging the statement).
      const statements = topLevelStatements(text) ?? [];
      const declared = new Set<string>();
      for (const edit of [...edits]) {
         const st = statements.find(
            (s) => s.from <= edit.from && edit.from < s.end,
         );
         const stub = [...stubOf.values()].find((v) =>
            edit.text.includes(`'${v.name}'`),
         )!;
         if (declared.has(stub.typeName)) continue;
         declared.add(stub.typeName);
         edits.push({
            from: st?.from ?? 0,
            to: st?.from ?? 0,
            text: `type: ${stub.typeName} is { ${stub.fields} }\n`,
         });
      }
      let source = text;
      for (const edit of edits.sort((a, b) => b.from - a.from || b.to - a.to)) {
         source =
            source.slice(0, edit.from) + edit.text + source.slice(edit.to);
      }
      plan.rewrites.push({
         modelPath,
         source: `##! experimental.virtual_source\n${source}`,
      });
   }
   return plan;
}
