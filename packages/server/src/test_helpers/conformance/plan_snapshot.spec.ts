// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A plan snapshot names the staged package as `<pkg>` in every fact, and none
 * but the compiler key follows the stage's folder, so two runs (two stages,
 * two machines) give the same snapshot and a plan-diff row's digest is stable.
 */

import { afterAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { pathToFileURL } from "url";
import { COMPILE_ROOT, compileURL } from "../../service/core/compile_root";
import { normalizer, type PlanSnapshot, planSnapshot } from "./plan_snapshot";

const dirs: string[] = [];
afterAll(() => {
   for (const d of dirs) fs.rmSync(d, { recursive: true, force: true });
});

function tempDir(prefix: string): string {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
   dirs.push(dir);
   return dir;
}

describe("normalizer", () => {
   it("rewrites the package's path as a path, a file URL, through a symlink, and escaped in JSON", () => {
      const real = tempDir("plan-snapshot-real-");
      const pkg = path.join(real, "env", "pkg");
      fs.mkdirSync(pkg, { recursive: true });
      const link = path.join(tempDir("plan-snapshot-link-"), "stage");
      fs.symlinkSync(real, link);
      const norm = normalizer(path.join(link, "env", "pkg"));
      const realPkg = fs.realpathSync(pkg);
      expect(norm(`a@${pathToFileURL(realPkg).href}/m.malloy`)).toBe(
         "a@<pkg>/m.malloy",
      );
      expect(norm(`${path.join(link, "env", "pkg")}/m.malloy`)).toBe(
         "<pkg>/m.malloy",
      );
      expect(norm(JSON.stringify({ upstream: `a@${realPkg}/m.malloy` }))).toBe(
         '{"upstream":"a@<pkg>/m.malloy"}',
      );
   });

   it("still rewrites a package path that no longer exists", () => {
      const gone = path.join(tempDir("plan-snapshot-gone-"), "env", "pkg");
      expect(normalizer(gone)(`${pathToFileURL(gone).href}/m.malloy`)).toBe(
         "<pkg>/m.malloy",
      );
   });
});

describe.skipIf(process.platform === "win32")("the compile folder", () => {
   it("is written as the package's, however it is spelled", () => {
      const norm = normalizer(path.join(os.tmpdir(), "env", "pkg"));
      expect(norm(`o@${compileURL("m.malloy").href}`)).toBe("o@<pkg>/m.malloy");
      expect(norm(COMPILE_ROOT)).toBe("<pkg>");
   });
});

/**
 * `snapshot` without the one fact that follows the stage: Malloy hashes the
 * sandbox's working folder into it. A plan-diff plans both sides in one stage,
 * so a compiler key that differs there is a real change, and is reported.
 */
function withoutCompilerKeys(snapshot: PlanSnapshot): PlanSnapshot {
   return {
      ...snapshot,
      sources: Object.fromEntries(
         Object.entries(snapshot.sources).map(([id, source]) => [
            id,
            { ...source, compilerKey: undefined },
         ]),
      ),
   };
}

describe("planSnapshot", () => {
   it(
      "is the same whichever stage it is planned in, but for the compiler key",
      async () => {
         const pkg = tempDir("plan-snapshot-pkg-");
         fs.writeFileSync(
            path.join(pkg, "publisher.json"),
            JSON.stringify({ name: "ps", version: "1.0.0" }),
         );
         fs.writeFileSync(
            path.join(pkg, "orders.csv"),
            "id,region,amount\n1,west,10\n2,east,20\n",
         );
         fs.writeFileSync(
            path.join(pkg, "m.malloy"),
            [
               "##! experimental.persistence",
               "source: orders is duckdb.table('orders.csv')",
               '#(materialize) name="ps_rollup"',
               "source: rollup is orders -> { group_by: region; aggregate: total is amount.sum() }",
               '#(materialize) name="ps_by_region"',
               "source: by_region is rollup -> { group_by: region; aggregate: t is total.sum() }",
               "#(materialize)",
               "source: by_id is orders -> { group_by: id }",
               "",
            ].join("\n"),
         );
         const plan = async () => {
            const stage = tempDir("plan-snapshot-stage-");
            const snapshot = await planSnapshot({
               packageDir: pkg,
               stage,
            });
            const text = JSON.stringify(snapshot);
            expect(text).not.toContain(stage);
            expect(text).not.toContain(fs.realpathSync(stage));
            return snapshot;
         };
         const first = await plan();
         const dependsOn = first.sources["by_region@<pkg>/m.malloy"]?.dependsOn;
         // Not vacuous: the chained build reads its upstream.
         expect(dependsOn).toEqual(["rollup@<pkg>/m.malloy"]);
         for (const source of Object.values(first.sources)) {
            // The plan compiled again agrees with the load's.
            expect(source.textAddress).toBe(source.sourceEntityId);
            expect(source.compilerKey).toMatch(/^[0-9a-f]{64}$/);
         }
         expect(
            Object.values(first.sources).map((s) => [s.name, s.tableName]),
         ).toEqual(
            expect.arrayContaining([
               ["rollup", "ps_rollup"],
               ["by_region", "ps_by_region"],
               ["by_id", expect.stringMatching(/__by_id__p[0-9a-f]{8}$/)],
            ]),
         );
         expect(withoutCompilerKeys(await plan())).toEqual(
            withoutCompilerKeys(first),
         );
      },
      { timeout: 120000 },
   );
});
