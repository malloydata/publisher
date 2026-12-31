// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The text a load generates for a hand-written `#(extract)`: each target
 * re-rooted on its copy, its outputs carrying the notes they carry live,
 * and an extract chained on another's copy. Whatever the author's notes,
 * comments and line endings, that text compiles, keeps every line where it
 * was, and its outputs read back with their notes as written. The server
 * load of the same layouts is
 * tests/integration/extracts/extract_generated_text.integration.spec.ts.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { Annotations, MalloyConfig, Runtime } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { pathToFileURL } from "url";
import {
   managedSchemas,
   recordConnectionType,
} from "../connections/connection_type";
import { recordManagedScope } from "../connections/types/ducklake_catalog";
import { snapshotsChangingTables } from "../materialization/run/extract_catalog";
import { ExtractBinder } from "./extract_binding";

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "extract-reroot-text-"));
const lake = path.join(tmp, "data") + "/";
const catalog = {
   postgresConnection: { host: "catalog.test", port: 5432, databaseName: "l" },
};

function session(name: string): DuckDBConnection {
   return new DuckDBConnection({
      name,
      databasePath: ":memory:",
      workingDirectory: tmp,
   });
}

let origin: DuckDBConnection;
let managed: DuckDBConnection;
/** The copies a re-rooted file reads, by target name. */
let copies: DuckDBConnection;
const destinations = new MalloyConfig({ connections: {} });

beforeAll(async () => {
   origin = session("pg");
   await origin.runSQL(
      "CREATE TABLE events AS SELECT * FROM (VALUES ('a', 1::BIGINT), ('a', 2), ('b', 3)) t(kind, id)",
   );
   await origin.runSQL(
      "CREATE TABLE raw_accounts AS SELECT 1::BIGINT AS id, {'name': 'x'} AS raw",
   );
   copies = session("credible_copies");
   managed = recordConnectionType(session("credible"), "ducklake", {
      managed: true,
      schemas: managedSchemas(),
      config: {
         name: "credible",
         type: "ducklake",
         managed: true,
         ducklakeConnection: { catalog, storage: { bucketUrl: lake } },
      },
   });
   recordManagedScope(managed, "credible", [`${lake}main/`]);
});

afterAll(async () => {
   await origin?.close();
   await managed?.close();
   await copies?.close();
   fs.rmSync(tmp, { recursive: true, force: true });
});

/** `text`, as package `name`'s one file, re-rooted as its load compiles it. */
async function rerooted(name: string, text: string) {
   const dir = path.join(tmp, name);
   fs.mkdirSync(dir);
   fs.writeFileSync(path.join(dir, "m.malloy"), text);
   const binder = new ExtractBinder(
      { packageName: name, packagePath: dir },
      {
         environmentName: "e",
         snapshotsChangingTables,
         destinations: () =>
            [
               {
                  name: "credible",
                  type: "ducklake",
                  ducklakeConnection: {
                     catalog,
                     storage: { bucketUrl: lake },
                     destinationSchema: "extracts",
                  },
               },
            ] as never,
         destinationConfig: () => destinations,
      },
      async (n) => (n === "credible" ? managed : origin) as never,
      {
         async predict(query) {
            return {
               columns: query.fields.map((f) => ({
                  name: f.name,
                  duckdbType: f.type === "number" ? "BIGINT" : "VARCHAR",
               })),
            };
         },
      },
   );
   const [file] = await binder.rerootedFiles(await binder.scan());
   return {
      url: pathToFileURL(path.join(dir, "m.malloy")),
      source: file.source,
   };
}

/** `query`'s output fields over `source`, each with its notes, trimmed. */
async function outputs(
   url: URL,
   source: string,
   query: string,
): Promise<{ name: string; notes: string[] }[]> {
   const runtime = new Runtime({
      urlReader: { readURL: async () => source },
      connections: {
         lookupConnection: async (n) => (n === "credible" ? copies : origin),
      },
   });
   const prepared = await runtime
      .loadModel(url)
      .loadQuery(query)
      .getPreparedResult();
   return (
      prepared.resultExplore.structDef as {
         fields: { name: string; annotations?: never }[];
      }
   ).fields.map((f) => ({
      name: f.name,
      notes: new Annotations(f.annotations).texts().map((t) => t.trim()),
   }));
}

const DOC = "#|(doc)\nA multi-line doc\non an output field.";

/**
 * Each layout, named: its file, the copy tables its re-root reads, a query
 * over the re-rooted file, and that query's outputs with their notes.
 */
const LAYOUTS: {
   layout: string;
   text: string;
   tables: Record<string, string>;
   query: string;
   expected: { name: string; notes: string[] }[];
}[] = [
   {
      layout:
         "an extract over another extract whose output carries a multi-line #| note",
      text: `#(extract) into="credible.base_rows"
source: base_rows is pg.table('main.events') -> {
  group_by:
    #(column) compare="exact"
    #|(doc)
      A multi-line doc
      on an output field.
    |#
    kind
    id
}

#(extract) into="credible.derived_rows"
source: derived_rows is base_rows -> {
  group_by: kind
  aggregate: n is count()
}
`,
      tables: {
         base_rows: "SELECT 'a' AS kind, 1::BIGINT AS id",
         derived_rows: "SELECT 'a' AS kind, 2::BIGINT AS n",
      },
      query: "run: base_rows -> { select: kind, id }",
      expected: [
         { name: "kind", notes: [DOC] },
         { name: "id", notes: [] },
      ],
   },
   {
      layout:
         "#(column) and #| notes in the last stage of a multi-stage query, with an extension after it",
      text: `#(extract) into="credible.accounts"
source: accounts is pg.table('main.raw_accounts') -> {
  select: id, raw
} -> {
  select:
    id
    #(column) compare="exact"
    #|(doc)
      The account's name.
    |#
    name is raw.name
} extend {
  dimension: has_name is name is not null
}
`,
      tables: { accounts: "SELECT 1::BIGINT AS id, 'x' AS name" },
      query: "run: accounts -> { select: id, name, has_name }",
      expected: [
         { name: "id", notes: [] },
         { name: "name", notes: ["#|(doc)\nThe account's name."] },
         { name: "has_name", notes: [] },
      ],
   },
   {
      layout:
         "a #| note holding } and {, and one whose text runs on its opening line",
      text: `#(extract) into="credible.braces"
source: braces is pg.table('main.events') -> {
  group_by:
    #|(doc)
      Reads { kind } as written }
    |#
    kind
    #|(doc) on its opening line
    |#
    id
}
`,
      tables: { braces: "SELECT 'a' AS kind, 1::BIGINT AS id" },
      query: "run: braces -> { select: kind, id }",
      expected: [
         { name: "kind", notes: ["#|(doc)\nReads { kind } as written }"] },
         { name: "id", notes: ["#|(doc) on its opening line"] },
      ],
   },
   {
      layout:
         "#(column) notes in the last stage of a multi-stage query, with an extension after it (as reported)",
      text: `#(extract) into="credible.accounts_reported"
source: accounts_reported is pg.table('main.raw_accounts') -> {
  select: id, raw
} -> {
  select:
    id
    #(column) compare="exact"
    name is raw.name
} extend {
  dimension: has_name is name is not null
}
`,
      tables: { accounts_reported: "SELECT 1::BIGINT AS id, 'x' AS name" },
      query: "run: accounts_reported -> { select: id, name, has_name }",
      expected: [
         { name: "id", notes: [] },
         { name: "name", notes: [] },
         { name: "has_name", notes: [] },
      ],
   },
   {
      layout:
         "a #| note whose body, dedented, reads as a closer, a field and an opener",
      text: `#(extract) into="credible.hostile"
source: hostile is pg.table('main.events') -> {
  group_by:
    #|(doc)
      |#
      injected is 42
        #|
      |##
      } {
    |#
    kind
    id
}
`,
      tables: { hostile: "SELECT 'a' AS kind, 1::BIGINT AS id" },
      query: "run: hostile -> { select: kind, id }",
      expected: [
         {
            name: "kind",
            notes: ["#|(doc)\n|#\ninjected is 42\n  #|\n|##\n} {"],
         },
         { name: "id", notes: [] },
      ],
   },
   {
      layout: "a window calculation over a cast, a #(column) note in its stage",
      text: `#(extract) into="credible.stays"
source: stays is pg.table('main.events') -> {
  group_by:
    #(column) compare="exact"
    kind
    entered_epoch is id::number
  calculate: left_epoch is lead(entered_epoch) {
    partition_by: kind
    order_by: entered_epoch asc
  }
}
`,
      tables: {
         stays: "SELECT 'a' AS kind, 1::BIGINT AS entered_epoch, 2::BIGINT AS left_epoch",
      },
      query: "run: stays -> { select: kind, entered_epoch, left_epoch }",
      expected: [
         { name: "kind", notes: [] },
         { name: "entered_epoch", notes: [] },
         { name: "left_epoch", notes: [] },
      ],
   },
   {
      layout: "a note on the last line before the stage's closing brace",
      text: `#(extract) into="credible.last_note"
source: last_note is pg.table('main.events') -> {
  group_by: kind
  aggregate:
    # label="Rows"
    n is count() }
source: after is pg.table('main.events')
`,
      tables: { last_note: "SELECT 'a' AS kind, 1::BIGINT AS n" },
      query: "run: last_note -> { select: kind, n }",
      expected: [
         { name: "kind", notes: [] },
         { name: "n", notes: ['# label="Rows"'] },
      ],
   },
   {
      layout: 'a #" note holding a brace, between notes and fields',
      text: `#(extract) into="credible.commented"
source: commented is pg.table('main.events') -> {
  group_by:
    #" a comment that closes } nothing
    # label="Kind"
    kind  #" and a trailing one {
    id
}
`,
      tables: { commented: "SELECT 'a' AS kind, 1::BIGINT AS id" },
      query: "run: commented -> { select: kind, id }",
      expected: [
         {
            name: "kind",
            notes: ['#" a comment that closes } nothing', '# label="Kind"'],
         },
         { name: "id", notes: ['#" and a trailing one {'] },
      ],
   },
   {
      layout: "CRLF line endings, with a multi-line #| note",
      text: `#(extract) into="credible.crlf"
source: crlf is pg.table('main.events') -> {
  group_by:
    #|(doc)
      A multi-line doc
      on an output field.
    |#
    kind
    # label="Id"
    id
}
`.replace(/\n/g, "\r\n"),
      tables: { crlf: "SELECT 'a' AS kind, 1::BIGINT AS id" },
      query: "run: crlf -> { select: kind, id }",
      expected: [
         { name: "kind", notes: [DOC] },
         { name: "id", notes: ['# label="Id"'] },
      ],
   },
];

describe("a hand-written extract's re-rooted text", () => {
   for (const [
      i,
      { layout, text, tables, query, expected },
   ] of LAYOUTS.entries()) {
      it(`compiles, every line in place, its outputs' notes as written: ${layout}`, async () => {
         for (const [table, select] of Object.entries(tables)) {
            await copies.runSQL(
               `CREATE OR REPLACE TABLE ${table} AS ${select}`,
            );
         }
         const { url, source } = await rerooted(`layout_${i}`, text);
         expect(source.split("\n").length).toBe(text.split("\n").length);
         // Every extract query is re-rooted: only a source that is no
         // target still reads the origin.
         expect(source.replace(/^source: after .*$/m, "")).not.toContain(
            "pg.table",
         );
         // As live outputs them, but #(column), which says how the extract
         // builds the column and is never carried.
         const live = await outputs(url, text, query);
         expect(
            live.map((o) => ({
               ...o,
               notes: o.notes.filter((n) => !n.startsWith("#(column)")),
            })),
         ).toEqual(expected);
         expect(await outputs(url, source, query)).toEqual(expected);
         // No note adds, drops or renames an output: each target's columns
         // re-rooted are its columns live.
         for (const target of Object.keys(tables)) {
            const all = `run: ${target} -> { select: * }`;
            const names = async (text: string) =>
               (await outputs(url, text, all)).map((o) => o.name).sort();
            expect(await names(source)).toEqual(await names(text));
         }
      });
   }
});
