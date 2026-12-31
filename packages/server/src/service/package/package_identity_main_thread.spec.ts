// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package that declares skill sets at their ceilings (32 sets, each with
 * SKILL_SET_INLINE_MAX_FILES inline files and 200 listed files) is walked and
 * hashed in the package-load worker, so loading or reloading it never holds the
 * event loop: the main thread receives the result and adopts it. The
 * inline-file cap is the one the walk's cost grows with, and is set to the most
 * this bound lets a set carry. Read on the main thread the same walk would hold
 * the loop for seconds (`perf:skills-reload` prints it).
 *
 * The cap package is the one `perf:skills-reload` measures
 * (tests/perf/skills_cap_package.ts), loaded through the real pool.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { FixedConnectionMap, MalloyConfig } from "@malloydata/malloy";
import {
   afterAll,
   afterEach,
   beforeAll,
   beforeEach,
   describe,
   expect,
   it,
} from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import {
   PackageLoadPool,
   __setPackageLoadPoolForTests,
} from "./load/package_load_pool";
import {
   CAP_SETS,
   CAP_SHAPE,
   FRONTMATTER_AT_CAP_SHAPE,
   FRONTMATTER_SHAPE,
   writeCapPackage,
   type Shape,
} from "../../../tests/perf/skills_cap_package";
import { servedFromFolder } from "../../test_helpers/package_from_folder";
import type { Package } from "./package";
import {
   SKILL_SET_ASSETS_MAX_FILES,
   SKILL_SET_INLINE_MAX_FILES,
   SKILL_SET_MARKDOWN_MAX_BYTES,
} from "../skills/package_workflows";

/** The longest any one task may hold the event loop while a cap-size package loads or reloads, ms: Linux measures 25-42 ms, about 64 ms with every skill's frontmatter at its 256-value cap, and the synchronous walk this replaced ~800 ms. */
const MAX_BLOCK_MS = 250;

/** 266 empty mappings, just past the value cap: main's share is the same as at the bench's 4 KiB, whose ~10 s worker walk under CI's coverage run let the runner's own pauses land in the probe (317 ms and 1.8 s). */
const PAST_CAP_SHAPE: Shape = { ...FRONTMATTER_SHAPE, frontmatter: 800 };

describe("loading and reloading a cap-size package", () => {
   let dir: string;
   let duckdb: DuckDBConnection;
   let malloyConfig: MalloyConfig;

   beforeAll(async () => {
      await __setPackageLoadPoolForTests(new PackageLoadPool(1));
   });

   afterAll(async () => {
      await __setPackageLoadPoolForTests(null);
   });

   beforeEach(() => {
      dir = fs.mkdtempSync(path.join(os.tmpdir(), "publisher-cap-block-"));
      fs.writeFileSync(
         path.join(dir, "model.malloy"),
         `source: t is duckdb.sql("select 1 as id")\n`,
      );
      duckdb = new DuckDBConnection("duckdb", ":memory:");
      malloyConfig = new MalloyConfig({ connections: {} });
      malloyConfig.wrapConnections(
         () => new FixedConnectionMap(new Map([["duckdb", duckdb]]), "duckdb"),
      );
   });

   afterEach(async () => {
      await duckdb.close();
      fs.rmSync(dir, { recursive: true, force: true });
   });

   /** Writes the cap package of `shape`, loads it once to start the worker and warm the compiler and the page cache, then loads it under the event-loop probe. On Linux it keeps the quietest of up to three probed loads: a block in the code holds every load, while a pause of the CI runner's own (317 ms to 1.8 s seen) lands in one. */
   async function loadUnderProbe(
      shape: Shape,
   ): Promise<{ pkg: Package; maxBlockMs: number }> {
      const declared = writeCapPackage(dir, CAP_SETS, shape);
      fs.writeFileSync(
         path.join(dir, "publisher.json"),
         JSON.stringify({ name: "pkg", version: "1", ...declared }),
      );
      await servedFromFolder({
         environmentName: "env",
         packageName: "pkg",
         packagePath: dir,
         connections: malloyConfig,
      });

      let quietest = await probeOneLoad();
      for (
         let trial = 1;
         trial < 3 &&
         process.platform === "linux" &&
         quietest.maxBlockMs >= MAX_BLOCK_MS;
         trial++
      ) {
         const next = await probeOneLoad();
         if (next.maxBlockMs < quietest.maxBlockMs) quietest = next;
      }
      return quietest;
   }

   async function probeOneLoad(): Promise<{
      pkg: Package;
      maxBlockMs: number;
   }> {
      // The event loop's longest gap: a 10 ms timer's lateness, as the
      // main-thread regression probe measures it.
      let maxBlockMs = 0;
      let last = performance.now();
      const timer = setInterval(() => {
         const now = performance.now();
         maxBlockMs = Math.max(maxBlockMs, now - last - 10);
         last = now;
      }, 10);
      let pkg!: Package;
      try {
         await Bun.sleep(20);
         last = performance.now();
         const served = await servedFromFolder({
            environmentName: "env",
            packageName: "pkg",
            packagePath: dir,
            connections: malloyConfig,
         });
         pkg = await served.reload();
         // A last tick, so a block at the very end is measured too.
         await Bun.sleep(20);
      } finally {
         clearInterval(timer);
      }
      return { pkg, maxBlockMs };
   }

   /** Hosted macOS and Windows runners exceed 500 ms here at random (1.4 s once on macOS), so the bound holds on Linux only, where main-thread-regression is calibrated too. */
   const expectBounded = (maxBlockMs: number) => {
      if (process.platform === "linux") {
         expect(maxBlockMs).toBeLessThan(MAX_BLOCK_MS);
      }
   };

   // Three cap-size loads take ~33 s on a macOS runner and over 80 s on a slow one.
   it("never holds the event loop for long, receipt of the worker's result included", async () => {
      const { pkg, maxBlockMs } = await loadUnderProbe(CAP_SHAPE);

      // The walk ran, and served every set whole: a set past a cap would be refused, which is less work.
      expect(pkg.listWorkflows().map((w) => w.name)).toEqual([
         "w0",
         "w1",
         "w2",
         "w3",
      ]);
      expect(pkg.listWorkflows().flatMap((w) => w.skillSetNames)).toHaveLength(
         CAP_SETS,
      );
      expect(pkg.defaultSkills().skills.length).toBeGreaterThan(0);
      expect(pkg.getPackageMetadata().warnings ?? []).toEqual([]);
      // Every set spends its caps, so the block above is the most a set can cost.
      const sets = pkg
         .listWorkflows()
         .flatMap((w) => pkg.getWorkflow(w.name)!.skillSets);
      expect(sets).toHaveLength(CAP_SETS);
      expect(sets.reduce((n, set) => n + set.skills.length, 0)).toBe(
         CAP_SETS * SKILL_SET_INLINE_MAX_FILES,
      );
      expect(sets.reduce((n, set) => n + (set.assets?.length ?? 0), 0)).toBe(
         CAP_SETS * SKILL_SET_ASSETS_MAX_FILES,
      );
      for (const set of sets) {
         const bytes = (set.skills as Array<{ file_contents: string }>).reduce(
            (n, file) => n + Buffer.byteLength(file.file_contents),
            0,
         );
         expect(bytes).toBeLessThanOrEqual(SKILL_SET_MARKDOWN_MAX_BYTES);
         expect(bytes).toBeGreaterThan(0.99 * SKILL_SET_MARKDOWN_MAX_BYTES);
      }
      expectBounded(maxBlockMs);
   }, 180_000);

   it("never holds the event loop for long when every set holds the most skills, each with a frontmatter past the reader's value cap", async () => {
      const { pkg, maxBlockMs } = await loadUnderProbe(PAST_CAP_SHAPE);

      // The frontmatter is past the reader's value cap, so each skill is served with the finding and an empty one.
      const sets = pkg
         .listWorkflows()
         .flatMap((w) => pkg.getWorkflow(w.name)!.skillSets);
      expect(sets).toHaveLength(CAP_SETS);
      expect(sets.reduce((n, set) => n + set.skills.length, 0)).toBe(
         CAP_SETS * PAST_CAP_SHAPE.inline,
      );
      expect(
         pkg
            .getPackageMetadata()
            .warnings?.some((w) => w.message.includes("more than 256 values")),
      ).toBe(true);
      expectBounded(maxBlockMs);
   }, 180_000);

   it("never holds the event loop for long when every skill's frontmatter holds the most values the reader clones", async () => {
      const { pkg, maxBlockMs } = await loadUnderProbe(
         FRONTMATTER_AT_CAP_SHAPE,
      );

      // At the cap, so every skill is read whole: the largest clone the worker sends across, ~250 objects in each of 2,048 skills.
      const sets = pkg
         .listWorkflows()
         .flatMap((w) => pkg.getWorkflow(w.name)!.skillSets);
      expect(sets).toHaveLength(CAP_SETS);
      expect(sets.reduce((n, set) => n + set.skills.length, 0)).toBe(
         CAP_SETS * FRONTMATTER_AT_CAP_SHAPE.inline,
      );
      expect(pkg.getPackageMetadata().warnings ?? []).toEqual([]);
      expectBounded(maxBlockMs);
   }, 180_000);
});
