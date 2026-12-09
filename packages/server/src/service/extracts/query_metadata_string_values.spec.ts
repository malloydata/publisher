// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `query_metadata` holds string properties only (docs/query-metadata.md): a
 * number, a boolean or a date fails the load on `#(materialize)` and on
 * `#(extract)` alike, and a `storage=` rewrite carries one as the string it
 * reads as.
 */

import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { scanExtracts } from "./extract_scan";
import { generatedTableName } from "./storage_rewrite";
import { planModelMaterialize } from "../materialization/plan/materialize_plan";
import { testFileURL, testSourceID } from "../../test_helpers/test_file_url";

const dirs: string[] = [];

afterEach(() => {
   for (const dir of dirs.splice(0)) {
      fs.rmSync(dir, { recursive: true, force: true });
   }
});

const ROWS =
   "source: orders is pg.table('public.orders') -> { select: id, seq }";

async function scan(note: string) {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "query-metadata-typed-"));
   dirs.push(dir);
   fs.writeFileSync(path.join(dir, "m.malloy"), `${note}\n${ROWS}\n`);
   return scanExtracts({
      packagePath: dir,
      storage: {
         managedOver: (d: string) => (d === "lake" ? "credible" : undefined),
         sourceRoots: async () => new Map(),
      },
   });
}

function materializeReason(keys: string): string | undefined {
   const text = `#(materialize) ${keys}`;
   return planModelMaterialize({
      orders: {
         sourceID: testSourceID("orders", "pkg", "m.malloy"),
         annotations: {
            notes: [
               {
                  text: `${text}\n`,
                  at: {
                     url: testFileURL("pkg", "m.malloy"),
                     range: {
                        start: { line: 0, character: 0 },
                        end: { line: 0, character: text.length },
                     },
                  },
               },
            ],
         },
         fields: [{ name: "id", type: "number" }],
      } as never,
   }).refused[0]?.reason;
}

const TYPED = [
   ["query_metadata.cost_center=42", "cost_center"],
   ["query_metadata.billable=@true", "billable"],
   ["query_metadata.since=@2024-01-01", "since"],
];

describe("a query_metadata value that is not a string", () => {
   it("fails #(materialize) and #(extract) alike, naming the property", async () => {
      for (const [keys, property] of TYPED) {
         const problem = `\`query_metadata.${property}\` must be a plain name with a string value`;
         expect([keys, materializeReason(keys)]).toEqual([
            keys,
            `#(materialize) ${problem}`,
         ]);
         const s = await scan(`#(extract) into="credible.orders" ${keys}`);
         expect(s.declarations).toEqual([]);
         expect([keys, s.findings.map((f) => [f.code, f.message])]).toEqual([
            keys,
            [["extract-invalid", `#(extract) on orders: ${problem}`]],
         ]);
      }
   });

   it("still reads a quoted or bare-word value as the string it is", async () => {
      expect(
         materializeReason(
            'query_metadata.cost_center="42" query_metadata.tier=gold',
         ),
      ).toBeUndefined();
      const s = await scan(
         '#(extract) into="credible.orders" query_metadata.cost_center="42" query_metadata.tier=gold',
      );
      expect(s.findings).toEqual([]);
      expect(s.declarations[0].queryMetadata).toEqual({
         cost_center: "42",
         tier: "gold",
      });
   });

   it("is carried by a storage= rewrite as the string it reads as, with a warning", async () => {
      const s = await scan(
         '#@ persist storage="lake" query_metadata.cost_center=42 query_metadata.billable=@true',
      );
      expect(s.findings).toEqual([]);
      const into = generatedTableName("m.malloy", { name: "orders" });
      expect(s.texts?.get("m.malloy")?.split("\n")[0]).toBe(
         `#(extract) into="credible.${into}" query_metadata.cost_center="42" query_metadata.billable="true"`,
      );
      expect(s.declarations[0].queryMetadata).toEqual({
         cost_center: "42",
         billable: "true",
      });
      const warned = (s.storageWarnings ?? []).map((w) => w.message).join("\n");
      expect(warned).toContain(
         'query_metadata.cost_center, a number, is carried onto its extract as query_metadata.cost_center="42", the string query metadata holds: write it so',
      );
      expect(warned).toContain(
         'query_metadata.billable, a boolean, is carried onto its extract as query_metadata.billable="true", the string query metadata holds: write it so',
      );
   });
});
