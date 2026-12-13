// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { scanExtracts } from "./extract_scan";

const dirs: string[] = [];

function pkg(text: string): string {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "extract-sub-key-"));
   dirs.push(dir);
   fs.writeFileSync(path.join(dir, "m.malloy"), text);
   return dir;
}

afterEach(() => {
   for (const dir of dirs.splice(0)) {
      fs.rmSync(dir, { recursive: true, force: true });
   }
});

const INCREMENTAL =
   'into="credible.a" refresh="incremental" watermark="updated_at" merge_key="id" lookback="2d"';

async function findings(extra: string) {
   const scan = await scanExtracts({
      packagePath: pkg(
         `#(extract) ${INCREMENTAL} ${extra}\nquery: a_extract is pg.table('public.t') -> { select: id, updated_at }\n`,
      ),
   });
   return scan;
}

describe("a sub-key under a carried #(extract) key", () => {
   it("binds the declaration with none", async () => {
      const scan = await findings("");
      expect(scan.findings).toEqual([]);
      expect(scan.declarations).toHaveLength(1);
   });

   for (const [key, extra] of [
      ["refresh.extra", 'refresh.extra="x"'],
      ["watermark.extra", 'watermark.extra="x"'],
      ["merge_key.extra", "merge_key.extra=1"],
      ["lookback.extra", "lookback.extra=true"],
      ["into.extra", 'into.extra="x"'],
      [
         "freshness.window.extra",
         'freshness.window="1h" freshness.window.extra="x"',
      ],
   ]) {
      it(`fails the load as extract-unknown-key, naming ${key}=`, async () => {
         const scan = await findings(extra);
         expect(scan.declarations).toEqual([]);
         expect(
            scan.findings.map((f) => ({ code: f.code, message: f.message })),
         ).toContainEqual({
            code: "extract-unknown-key",
            message: expect.stringContaining(
               `${key}= is not read on #(extract)`,
            ),
         });
      });
   }

   it("fails the load the same way in a block note, written as a block of its own", async () => {
      const scan = await scanExtracts({
         packagePath: pkg(`#|(extract)
  into="credible.a"
  refresh="incremental" watermark="updated_at"
  refresh { extra="x" }
|#
query: a_extract is pg.table('public.t') -> { select: id, updated_at }
`),
      });
      expect(scan.declarations).toEqual([]);
      expect(scan.findings.map((f) => [f.code, f.message])).toEqual([
         [
            "extract-unknown-key",
            "#(extract) on a_extract: refresh.extra= is not read on #(extract): refresh= takes one value, not keys of its own",
         ],
      ]);
   });
});
