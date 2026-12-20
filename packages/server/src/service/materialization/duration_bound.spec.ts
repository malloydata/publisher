// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Every duration a route reads is at most 24855 days (MAX_DURATION_SECONDS):
 * one written longer fails the load with the route's own `-invalid` code,
 * where it once loaded and later failed the freshness status with a
 * `RangeError`. The status paths read a time past the last a `Date` holds
 * as unreported, never as a throw.
 */

import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   BadRequestError,
   errorMapping,
   PackageManifestError,
} from "../../errors";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { Environment } from "../environment/environment";
import { scanExtracts } from "../extracts/extract_scan";
import {
   durationSeconds,
   durationTooLong,
   freshnessWindowSeconds,
   MAX_DURATION_SECONDS,
} from "./domain/freshness";
import { tableFreshnessStatus } from "./freshness_status";

const dirs: string[] = [];

afterEach(() => {
   for (const dir of dirs.splice(0)) {
      fs.rmSync(dir, { recursive: true, force: true });
   }
});

function tempDir(): string {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "duration-bound-"));
   dirs.push(dir);
   return dir;
}

const HEADER = `##! experimental { persistence }\n`;
const RAW = `source: raw is duckdb.sql("""SELECT 1 AS amount, 'A' AS category, TIMESTAMP '2024-01-01' AS at""")\n`;

/** Load `model` as a package's only file; the error it fails with, if any. */
async function load(
   model: string,
   manifest: Record<string, unknown> = { name: "pkg", version: "1.0.0" },
): Promise<unknown> {
   const envPath = path.join(tempDir(), "env");
   fs.mkdirSync(envPath, { recursive: true });
   writePackageFiles(
      path.join(envPath, "pkg"),
      { "model.malloy": model },
      { manifest },
   );
   try {
      const env = await Environment.create("testEnv", envPath, []);
      await env.addPackage("pkg");
      return undefined;
   } catch (error) {
      return error;
   }
}

describe("the duration bound", () => {
   it("reads 24855 days and refuses anything longer", () => {
      expect(MAX_DURATION_SECONDS).toBe(24_855 * 86_400);
      expect(MAX_DURATION_SECONDS).toBeLessThanOrEqual(2 ** 31 - 1);
      expect(freshnessWindowSeconds("24855d")).toBe(MAX_DURATION_SECONDS);
      expect(freshnessWindowSeconds("596520h")).toBe(MAX_DURATION_SECONDS);
      expect(freshnessWindowSeconds("3550w")).toBe(3550 * 604_800);
      for (const text of [
         "24856d",
         "3551w",
         "2147472001s",
         "20000000w",
         "9007199254740991s",
      ]) {
         expect(freshnessWindowSeconds(text)).toBeUndefined();
         expect(durationSeconds(text)).toBeUndefined();
         expect(durationTooLong(text)).toBe(true);
      }
      // Not a duration at all is not "too long".
      for (const text of ["0h", "soon", "1.5h", ""]) {
         expect(durationTooLong(text)).toBe(false);
      }
   });

   it("leaves a due time past the last a Date holds unreported, without throwing", () => {
      const status = tableFreshnessStatus({
         window: "20000000w",
         bound: { dataAsOf: "2024-01-01T00:00:00.000Z" } as never,
         now: new Date("2024-01-02T00:00:00.000Z"),
      });
      expect(status.freshnessWindow).toBe("20000000w");
      expect(status.nextDueAt).toBeUndefined();
   });
});

describe("a duration longer than 24855 days fails the load", () => {
   const cases: [name: string, model: string, code: string][] = [
      [
         "#(materialize) freshness.window",
         `${HEADER}${RAW}#(materialize) freshness.window="20000000w"\nsource: s is raw extend { dimension: c2 is category }\n`,
         "materialize-bad-value",
      ],
      [
         "#(materialize) freshness.max",
         `${HEADER}${RAW}#(materialize) freshness.window="1h" freshness.max="24856d"\nsource: s is raw extend { dimension: c2 is category }\n`,
         "materialize-bad-value",
      ],
      [
         "#(materialize) lookback",
         `${HEADER}${RAW}#(materialize) refresh="incremental" watermark="at" merge_key=["category"] lookback="20000000w"\nsource: s is raw extend { dimension: c2 is category }\n`,
         "materialize-bad-value",
      ],
      [
         "#(rollup) freshness.window",
         `${HEADER}${RAW}source: s is raw extend {\n  #(rollup) grain=["category"] freshness.window="20000000w"\n  measure: t is amount.sum()\n}\n`,
         "rollup-bad-value",
      ],
      [
         "#(rollup) freshness.max",
         `${HEADER}${RAW}source: s is raw extend {\n  #(rollup) grain=["category"] freshness.window="1h" freshness.max="24856d"\n  measure: t is amount.sum()\n}\n`,
         "rollup-bad-value",
      ],
      [
         "#(index) freshness.window",
         `${RAW}source: s is raw extend {\n  #(index) freshness.window="20000000w"\n  dimension: c2 is category\n}\n`,
         "index-bad-value",
      ],
   ];
   for (const [name, model, code] of cases) {
      it(`on ${name}, as ${code}`, async () => {
         const error = await load(model);
         expect(error).toBeInstanceOf(BadRequestError);
         expect(errorMapping(error).status).toBe(400);
         const message = (error as Error).message;
         expect(message).toContain(`[${code}]`);
         expect(message).toMatch(
            /longer than (24855|the most it takes, 365) days/,
         );
      });
   }

   it("loads a window of exactly 24855 days", async () => {
      expect(
         await load(
            `${HEADER}${RAW}#(materialize) freshness.window="24855d"\nsource: s is raw extend { dimension: c2 is category }\n`,
         ),
      ).toBeUndefined();
   });

   it("in publisher.json's materialization.freshness.window, as a 400", async () => {
      const error = await load(`${RAW}`, {
         name: "pkg",
         version: "1.0.0",
         materialization: { freshness: { window: "20000000w" } },
      });
      expect(error).toBeInstanceOf(PackageManifestError);
      expect((error as PackageManifestError).status).toBe(400);
      expect((error as Error).message).toContain("longer than 24855 days");
   });

   it("on #(extract) freshness.window, freshness.max and lookback, as extract-bad-value", async () => {
      const dir = tempDir();
      fs.writeFileSync(
         path.join(dir, "m.malloy"),
         `#(extract) into="credible.a" freshness.window="20000000w"
query: a_extract is pg.table('public.t') -> { select: * }

#(extract) into="credible.b" freshness.window="1h" freshness.max="24856d"
query: b_extract is pg.table('public.t') -> { select: * }

#(extract) into="credible.c" freshness.window="1h" refresh="incremental" watermark="at" merge_key=["id"] lookback="20000000w"
query: c_extract is pg.table('public.t') -> { select: * }
`,
      );
      const scan = await scanExtracts({ packagePath: dir });
      const findings = scan.findings.map((f) => [f.code, f.message]);
      expect(findings).toContainEqual([
         "extract-bad-value",
         expect.stringContaining(
            "#(extract) on a_extract: freshness.window= is longer than 24855 days",
         ),
      ]);
      expect(findings).toContainEqual([
         "extract-bad-value",
         expect.stringContaining(
            "#(extract) on b_extract: freshness.max= is longer than 24855 days",
         ),
      ]);
      expect(findings).toContainEqual([
         expect.any(String),
         expect.stringContaining("lookback= is longer than 24855 days"),
      ]);
      expect(scan.declarations).toEqual([]);
   });
});
