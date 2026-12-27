// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   InMemoryURLReader,
   Runtime,
} from "@malloydata/malloy";
import { dbmetaAnnotations } from "@malloydata/malloy/connection";
import { afterAll, describe, expect, it } from "bun:test";
import {
   annotationNearMisses,
   authoredNotes,
} from "../../model/annotation_near_miss";
import { PUBLISHER_ROUTES } from "./annotation_reader";
import {
   DBMETA_CONNECTION_NOTE_URL,
   DBMETA_BAD_VALUE_CODE,
   DBMETA_UNKNOWN_KEY_CODE,
} from "./dbmeta_note";
import { nearMissGateLines } from "../../materialization/plan/load_gate_text";
import { testFileURL } from "../../../test_helpers/test_file_url";

const duckdb = new DuckDBConnection("duckdb");
afterAll(async () => {
   await duckdb.close();
});

async function compile(text: string) {
   const runtime = new Runtime({
      urlReader: new InMemoryURLReader(
         new Map([
            [
               testFileURL("m.malloy"),
               `source: raw is duckdb.sql("SELECT 1 AS a, 2 AS b")\n${text}`,
            ],
         ]),
      ),
      connections: new FixedConnectionMap(
         new Map([["duckdb", duckdb]]),
         "duckdb",
      ),
   });
   return (await runtime.loadModel(new URL(testFileURL("m.malloy"))).getModel())
      ._modelDef;
}

/** Each finding on one note, as `[code, message, rewrite]`. */
function shown(text: string) {
   return annotationNearMisses([{ text }]).map((f) => [
      f.code,
      f.message,
      f.rewrite,
   ]);
}

const REMOVE_IT = "remove it: #(dbmeta) reads only description=";

describe("the #(dbmeta) key check", () => {
   it("closes the registry's key set at description", () => {
      expect([...(PUBLISHER_ROUTES.dbmeta?.keys ?? [])]).toEqual([
         "description",
      ]);
   });

   it("loads the one key it reads, glued or spaced, and the note a connection writes", () => {
      expect(shown('#(dbmeta) description="orders"')).toEqual([]);
      expect(shown('#(dbmeta)description="orders"')).toEqual([]);
      const written = dbmetaAnnotations({ description: 'a "quoted" table' })
         .annotations?.notes?.[0]?.text;
      expect(written).toBeDefined();
      expect(shown(written ?? "")).toEqual([]);
   });

   it("fails a note whose description cannot be read (D1)", () => {
      for (const note of [
         "#(dbmeta)",
         "#(dbmeta) description=123",
         '#(dbmeta) description=["a"]',
         "#(dbmeta) description",
         "#(dbmeta) description=@env.X",
      ]) {
         expect(shown(note).map(([code]) => code)).toEqual([
            DBMETA_BAD_VALUE_CODE,
         ]);
      }
   });

   it("leaves the notes a connection writes to Malloy, whatever keys they carry", () => {
      const written = dbmetaAnnotations({ description: "orders" }).annotations
         ?.notes?.[0];
      expect(written?.at.url).toBe(DBMETA_CONNECTION_NOTE_URL);
      const at = written?.at;
      expect(
         annotationNearMisses([
            { text: '#(dbmeta) description="orders" owner="finance"', at },
         ]),
      ).toEqual([]);
   });

   it("fails an unknown key, with a did-you-mean where one is close", () => {
      expect(shown('#(dbmeta) descripton="orders"')).toEqual([
         [
            DBMETA_UNKNOWN_KEY_CODE,
            '`#(dbmeta) descripton="orders"`: `descripton=` is not a key `#(dbmeta)` reads, so it does nothing (did you mean `description=`?)',
            REMOVE_IT,
         ],
      ]);
      expect(shown('#(dbmeta) description="orders" owner="finance"')).toEqual([
         [
            DBMETA_UNKNOWN_KEY_CODE,
            '`#(dbmeta) description="orders" owner="finance"`: `owner=` is not a key `#(dbmeta)` reads, so it does nothing',
            REMOVE_IT,
         ],
      ]);
      // The reader reads `description` as written: another case is another key.
      expect(shown('#(dbmeta) Description="orders"').map(([c]) => c)).toEqual([
         DBMETA_UNKNOWN_KEY_CODE,
      ]);
   });

   it("fails a nested path that is not read", () => {
      expect(
         shown('#(dbmeta) description="orders" description.lang="en"'),
      ).toEqual([
         [
            DBMETA_UNKNOWN_KEY_CODE,
            '`#(dbmeta) description="orders" description.lang="en"`: `description.lang=` is not a key `#(dbmeta)` reads, so it does nothing',
            REMOVE_IT,
         ],
      ]);
      expect(shown('#(dbmeta) owner.team="finance"').map(([, m]) => m)).toEqual(
         [
            '`#(dbmeta) owner.team="finance"`: `owner=` is not a key `#(dbmeta)` reads, so it does nothing',
         ],
      );
   });

   it("leaves a payload that does not parse to dbmeta-unparseable", () => {
      expect(shown('#(dbmeta) descripton="orders').map(([c]) => c)).toEqual([
         "dbmeta-unparseable",
      ]);
   });

   it("loads description everywhere the route attaches", async () => {
      const modelDef = await compile(`#(dbmeta) description="raw rows"
source: s is raw extend {
  #(dbmeta) description="a column"
  dimension: d is a
  #(dbmeta) description="a total"
  measure: total is b.sum()
  #(dbmeta) description="a view"
  view: v is { group_by: a }
  #(dbmeta) description="a join"
  join_one: r is raw on a = r.a
}
#(dbmeta) description="a query"
query: q is raw -> { group_by: a }
`);
      expect(annotationNearMisses(authoredNotes(modelDef))).toEqual([]);
   });

   it("fails the load with a line-first message on each field", async () => {
      const modelDef = await compile(`source: s is raw extend {
  #(dbmeta) descriptin="a column"
  dimension: d is a
}
#(dbmeta) owner="finance"
query: q is raw -> { group_by: a }
`);
      const findings = annotationNearMisses(authoredNotes(modelDef));
      expect(findings.map((f) => [f.code, f.subject])).toEqual([
         [DBMETA_UNKNOWN_KEY_CODE, "q"],
         [DBMETA_UNKNOWN_KEY_CODE, "s.d"],
      ]);
      expect(nearMissGateLines("m.malloy", findings)).toEqual([
         'm.malloy line 6: `#(dbmeta) owner="finance"`: `owner=` is not a key `#(dbmeta)` reads, so it does nothing; remove it: #(dbmeta) reads only description=. [dbmeta-unknown-key]',
         'm.malloy line 3: `#(dbmeta) descriptin="a column"`: `descriptin=` is not a key `#(dbmeta)` reads, so it does nothing (did you mean `description=`?); remove it: #(dbmeta) reads only description=. [dbmeta-unknown-key]',
      ]);
   });
});
