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

async function rewritten(notes: string) {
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
      note: s.texts?.get("m.malloy")?.split("\n")[0],
      into: `#(extract) into="credible.${generatedTableName("m.malloy", { name: "orders" })}"`,
   };
}

describe("a later note's nested deletion on a storage= declaration", () => {
   it("removes the key it deletes from the extract the rewrite writes", async () => {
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
         const { s, note, into } = await rewritten(notes);
         expect([notes, s.findings]).toEqual([notes, []]);
         expect([notes, s.storageWarnings ?? []]).toEqual([notes, []]);
         expect([notes, note]).toEqual([notes, `${into}${rest}`]);
      }
   });
});

describe("a rollup's storage= over a base that is not rewritten", () => {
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
      return {
         warnings: (s.storageWarnings ?? []).map((w) => w.code),
         text: s.texts
            ?.get("m.malloy")
            ?.split("\n")
            .slice(1, -3)
            .map((line) => line.trimEnd()),
      };
   }

   it("is dropped with a warning, unless a later line deletes it", async () => {
      expect(await rollup('  #(rollup) grain=["id"] storage="lake"')).toEqual({
         warnings: ["storage-rewritten"],
         text: ['  #(rollup) grain=["id"]'],
      });
      expect(
         await rollup(
            '  #(rollup) grain=["id"] storage="lake"\n  #(rollup) -storage',
         ),
      ).toEqual({
         warnings: [],
         text: [
            '  #(rollup) grain=["id"] storage="lake"',
            "  #(rollup) -storage",
         ],
      });
   });

   it("is dropped when written storage:=, as the warning says", async () => {
      expect(await rollup('  #(rollup) grain=["id"] storage:="lake"')).toEqual({
         warnings: ["storage-rewritten"],
         text: ['  #(rollup) grain=["id"]'],
      });
   });

   it("is found by the tag parser, never inside a quoted value", async () => {
      const { warnings } = await rollup(
         '  #(rollup) grain=["id"] name="s.storage=a"',
      );
      expect(warnings).toEqual([]);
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
