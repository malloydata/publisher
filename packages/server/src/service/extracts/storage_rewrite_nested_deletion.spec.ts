// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { scanExtracts } from "./extract_scan";
import { generatedTableName } from "./storage_rewrite";

const dirs: string[] = [];

afterEach(() => {
   for (const dir of dirs.splice(0)) {
      fs.rmSync(dir, { recursive: true, force: true });
   }
});

const ROWS =
   "source: orders is pg.table('public.orders') -> { select: id, seq }";

async function retired(notes: string) {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "storage-nested-del-"));
   dirs.push(dir);
   fs.writeFileSync(path.join(dir, "m.malloy"), `${notes}\n${ROWS}\n`);
   const s = await scanExtracts({
      packagePath: dir,
      storage: {
         managedOver: (d: string) => (d === "lake" ? "credible" : undefined),
         sourceRoots: async () => new Map(),
      },
   });
   return {
      s,
      message: s.findings[0]?.message,
      into: `#(extract) into="credible.${generatedTableName("m.malloy", { name: "orders" })}"`,
   };
}

describe("a later note's nested deletion on a storage= declaration", () => {
   it("removes the key it deletes from the #(extract) its refusal names", async () => {
      for (const [notes, rest] of [
         [
            '#@ persist storage="lake" freshness.window="1h" freshness.max="1d"\n#@ -freshness.window',
            ' freshness.max="1d"',
         ],
         [
            '#@ persist { storage="lake" freshness.window="1h" }\n#@ persist { freshness { -window } }',
            "",
         ],
         [
            '#(materialize) storage="lake" freshness.window="1h" query_metadata.team="a" query_metadata.tier="b"\n#(materialize) -query_metadata.team',
            ' freshness.window="1h" query_metadata.tier="b"',
         ],
         // The compiler keeps a deletion against a later `key=`: only
         // `key:=` sets a deleted key again.
         [
            '#(materialize) storage="lake" freshness.window="1h"\n#(materialize) -freshness.window\n#(materialize) freshness.window="2h"',
            "",
         ],
         [
            '#(materialize) storage="lake" freshness.window="1h"\n#(materialize) -freshness.window\n#(materialize) freshness.window:="2h"',
            ' freshness.window="2h"',
         ],
      ]) {
         const { s, message, into } = await retired(notes);
         expect([notes, s.findings.map((f) => f.code)]).toEqual([
            notes,
            [
               notes.startsWith("#@")
                  ? "persist-retired-key"
                  : "materialize-retired-key",
            ],
         ]);
         expect([notes, message]).toEqual([
            notes,
            expect.stringContaining(`write \`${into}${rest}\` in its place`),
         ]);
      }
   });
});

describe("a rollup's storage=", () => {
   async function rollup(notes: string) {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "storage-rollup-"));
      dirs.push(dir);
      fs.writeFileSync(
         path.join(dir, "m.malloy"),
         `source: orders is pg.table('public.orders') extend {\n${notes}\n  measure: n is count()\n}\n`,
      );
      const s = await scanExtracts({
         packagePath: dir,
         storage: {
            managedOver: () => undefined,
            sourceRoots: async () => new Map(),
         },
      });
      return s.findings.map((f) => f.code);
   }

   it("fails the load, unless a later line deletes it", async () => {
      expect(await rollup('  #(rollup) grain=["id"] storage="lake"')).toEqual([
         "rollup-retired-key",
      ]);
      expect(
         await rollup(
            '  #(rollup) grain=["id"] storage="lake"\n  #(rollup) -storage',
         ),
      ).toEqual([]);
   });

   it("fails the load when written storage:=", async () => {
      expect(await rollup('  #(rollup) grain=["id"] storage:="lake"')).toEqual([
         "rollup-retired-key",
      ]);
   });

   it("is found by the tag parser, never inside a quoted value", async () => {
      expect(
         await rollup('  #(rollup) grain=["id"] name="s.storage=a"'),
      ).toEqual([]);
   });
});

describe("an #(extract) deletion", () => {
   async function findings(line: string) {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "extract-del-"));
      dirs.push(dir);
      fs.writeFileSync(path.join(dir, "m.malloy"), `${line}\n${ROWS}\n`);
      const s = await scanExtracts({
         packagePath: dir,
         storage: {
            managedOver: () => undefined,
            sourceRoots: async () => new Map(),
         },
      });
      return s.findings.map((f) => f.code);
   }

   it("of a key it reads is fine; of any other, it is unknown", async () => {
      expect(
         await findings('#(extract) into="credible.orders" -lookback'),
      ).toEqual([]);
      expect(
         await findings('#(extract) into="credible.orders" -bogus'),
      ).toEqual(["extract-unknown-key"]);
   });
});
