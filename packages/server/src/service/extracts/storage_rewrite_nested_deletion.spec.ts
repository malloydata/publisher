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
         [
            '#(materialize) storage="lake" freshness.window="1h"\n#(materialize) -freshness.window\n#(materialize) freshness.window="2h"',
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
