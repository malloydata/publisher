// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs/promises";
import * as os from "os";
import * as path from "path";
import {
   type ExtractDeclarationFinding,
   ExtractDeclarationsRefusedError,
} from "../../errors";
import { withPackageRelativeErrors } from "../../package_relative_text";
import { callerVisibleEvent, Environment } from "./environment";

/**
 * A `#(extract)` finding's `detail` is for an operator: it keeps the
 * physical table and the host it names, but never a local server path,
 * which is stripped or made package-relative as its `message` is, on every
 * record /status reads (a load, a mount, a stale reload).
 */
const FINDING = (dir: string): ExtractDeclarationFinding => ({
   code: "extract-origin-incompatible",
   modelPath: "m.malloy",
   message: `duckdb could not describe orders_extract: IO Error: No files found that match the pattern "${dir}/data/orders.csv"`,
   detail: `connection: duckdb; query: SELECT * FROM read_csv('${dir}/data/orders.csv') JOIN pg.public.orders ON true; host: db.internal; error: IO Error: No files found that match the pattern "/srv/other/x.csv"`,
});

describe("an extract finding's detail on /status", () => {
   let rootDir: string;
   beforeEach(async () => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-detail-"));
   });
   afterEach(async () => {
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   it("names the package's own files package-relative when a load fails", async () => {
      const pkgDir = path.join(rootDir, "pkg");
      const error = await withPackageRelativeErrors(pkgDir, async () => {
         throw new ExtractDeclarationsRefusedError("m", [FINDING(pkgDir)]);
      }).catch((e: ExtractDeclarationsRefusedError) => e);
      const [f] = (error as ExtractDeclarationsRefusedError).findings;
      expect(f.detail).toContain("read_csv('data/orders.csv')");
      expect(f.message).toContain('"data/orders.csv"');
      expect(f.detail).not.toContain(rootDir);
      expect(f.detail).not.toContain("/srv/other");
      expect(f.detail).toContain("pg.public.orders");
      expect(f.detail).toContain("db.internal");
   });

   it("names no server path on a load, a mount or a stale reload record", () => {
      const finding = FINDING(rootDir);
      const strip = (f: ExtractDeclarationFinding | undefined) => {
         expect(f?.detail).not.toContain(rootDir);
         expect(f?.message).not.toContain(rootDir);
         expect(f?.detail).toContain("db.internal");
         expect(f?.detail).toContain("pg.public.orders");
      };
      for (const type of ["recordLoadError", "recordMountError"] as const) {
         const event = callerVisibleEvent({
            type,
            message: "m",
            extractFindings: [finding],
         });
         strip(
            "extractFindings" in event ? event.extractFindings?.[0] : undefined,
         );
      }
      const stale = callerVisibleEvent({
         type: "reloadFailed",
         stale: {
            message: "m",
            failedAt: "2026-12-09T00:00:00Z",
            extractFindings: [finding],
         },
      } as never);
      strip(
         (
            stale as unknown as {
               stale: { extractFindings: ExtractDeclarationFinding[] };
            }
         ).stale.extractFindings[0],
      );
   });

   it("reads back stripped from a mount error, as /status does", async () => {
      const envPath = path.join(rootDir, "env");
      await fs.mkdir(envPath, { recursive: true });
      const env = await Environment.create("e", envPath, []);
      env.setPackageMountError(
         "p",
         "it did not mount",
         new ExtractDeclarationsRefusedError("m", [FINDING(rootDir)]),
      );
      const [f] = env.getFailedExtractFindings().get("p") ?? [];
      expect(f?.detail).not.toContain(rootDir);
      expect(f?.detail).toContain("db.internal");
   });
});
