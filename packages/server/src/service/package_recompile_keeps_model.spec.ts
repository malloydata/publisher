// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A reload whose recompile fails for a file that compiled before keeps that
 * file's last good model when neither it nor anything it imports changed:
 * dropping the table one source reads must not take every source in the file
 * to a 424 (the model-wide compile error) on a worker that rebinds after the
 * drop. An author's edit that fails is never kept: its error replaces the
 * model, as it always did. The recompile's failure is the load
 * pool's outcome, set here, since this process still holds the schema it
 * read at load; the end-to-end drop is
 * tests/component/upstream_table_dropped_rebind.component.spec.ts.
 */
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { expectRefused } from "../test_helpers/expect_refused";
import fs from "fs/promises";
import os from "os";
import path from "path";
import {
   DatabaseBusyError,
   DuckDBInstanceReplacingError,
   DuckDBInstanceUnrecoverableError,
   DuckLakeCatalogUnavailableError,
   ServiceUnavailableError,
} from "../errors";
import { PackageLoadPool } from "../package_load/package_load_pool";
import { writePackageFiles } from "../test_helpers/temp_package";
import { unrecordedAudit } from "./access_record";
import { Environment } from "./environment";
import { parsePackageName } from "./identity";
import { MODEL_RECOMPILE_FAILED, type Package } from "./package";
import {
   packageLoadSignal,
   withPackageLoadDeadline,
} from "./package_load_deadline";

const MODEL = `##! experimental.persistence
#(materialize) name="gone_summary"
source: gone is duckdb.table('gone.csv') -> {
  group_by: a
  aggregate: n is count()
}

#(materialize) name="kept_summary"
source: kept is duckdb.table('kept.csv') -> {
  group_by: b
  aggregate: n is count()
}
`;

const DROPPED =
   "Error(s) compiling model: FILE: m.malloy line 3: Not found: Table gone.csv";

describe("a reload whose recompile fails for a file that compiled before", () => {
   let rootDir: string;
   let env: Environment;
   let pkg: Package;
   let loads: ReturnType<typeof spyOn> | undefined;

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-keep-"));
      const envPath = path.join(rootDir, "env");
      await fs.mkdir(envPath, { recursive: true });
      env = await Environment.create("testEnv", envPath, []);
      await env.installPackage("pkg", async (stagingPath) =>
         writePackageFiles(stagingPath, {
            "m.malloy": MODEL,
            "gone.csv": "a\n1\n2\n",
            "kept.csv": "b\nx\ny\ny\n",
            "base.malloy": "source: base is duckdb.table('kept.csv')\n",
            "user.malloy":
               'import "base.malloy"\nsource: user is base extend { measure: c is count() }\n',
         }),
      );
      pkg = await env.getPackage(parsePackageName("pkg"), false);
   });

   afterEach(async () => {
      loads?.mockRestore();
      loads = undefined;
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   /** Every recompile from now on fails `modelPath` with `message`. */
   const failRecompileOf = (modelPath: string, message: string) => {
      const original = PackageLoadPool.prototype.loadPackage;
      loads = spyOn(
         PackageLoadPool.prototype,
         "loadPackage",
      ).mockImplementation(async function (this: PackageLoadPool, request) {
         const outcome = await original.call(this, request);
         return {
            ...outcome,
            models: outcome.models.map((m) =>
               m.modelPath === modelPath
                  ? { ...m, compilationError: { name: "Error", message } }
                  : m,
            ),
         };
      });
   };

   const recompileWarnings = () =>
      (pkg.getPackageMetadata().warnings ?? []).filter(
         (w) => w.code === MODEL_RECOMPILE_FAILED,
      );

   const run = (query: string, modelPath = "m.malloy") =>
      pkg.getModel(modelPath)!.runQuery(unrecordedAudit(), {
         query,
         filterParams: {},
         givens: {},
         responseShape: "compact",
      });

   it("keeps serving the last good model, with a coded warning naming the file", async () => {
      const before = pkg.getModel("m.malloy")!;
      expect(before.getCompilationError()).toBeUndefined();
      await fs.rm(path.join(pkg.getPackagePath(), "gone.csv"));
      failRecompileOf("m.malloy", DROPPED);

      expect(await pkg.reloadAllModels({})).toBe(true);

      const after = pkg.getModel("m.malloy")!;
      expect(after).toBe(before);
      expect(after.getCompilationError()).toBeUndefined();
      const [warning, ...rest] = recompileWarnings();
      expect(rest).toEqual([]);
      expect(warning).toMatchObject({
         model: "m.malloy",
         reason: "compile_failed",
         severity: "warn",
      });
      expect(warning.message).toContain("its sources (gone, kept)");
      expect(warning.message).toContain("Not found: Table gone.csv");
      // Reported stale, as a failed package reload is.
      const stale = env.getStaleCompileErrors().get("pkg");
      expect(stale?.message).toContain("m.malloy did not recompile");
      expect(stale?.failedAt).toBeString();
      // But not a refused reload: its files are the kept model's.
      expect(env.getRefusedReloads().has("pkg")).toBe(false);
      // The kept model answers the source whose table is intact.
      const result = await run("run: kept -> { select: b, n; order_by: b }");
      expect(result.compactResult).toEqual([
         { b: "x", n: 1 },
         { b: "y", n: 2 },
      ]);
      // The dropped one fails alone, as its table now stands.
      await expect(run("run: gone -> { select: * }")).rejects.toThrow();
   });

   describe("a reload the pool refuses", () => {
      const refusals: Array<[string, () => Error]> = [
         ["a busy database", () => new DatabaseBusyError("duckdb", "busy")],
         [
            "a DuckDB instance being replaced",
            () => new DuckDBInstanceReplacingError(),
         ],
         [
            "a lost DuckDB instance",
            () => new DuckDBInstanceUnrecoverableError(),
         ],
         [
            "a lost DuckLake catalog",
            () => new DuckLakeCatalogUnavailableError("lake"),
         ],
      ];

      it.each(refusals)(
         "keeps serving the models compiled before it when it is %s",
         async (_name, make) => {
            const before = pkg.getModel("m.malloy")!;
            loads = spyOn(
               PackageLoadPool.prototype,
               "loadPackage",
            ).mockRejectedValue(make());

            expect(await pkg.reloadAllModels({})).toBe(false);

            expect(pkg.getModel("m.malloy")).toBe(before);
            expect(before.getCompilationError()).toBeUndefined();
            expect(
               recompileWarnings()
                  .map((w) => w.model)
                  .sort(),
            ).toEqual(["base.malloy", "m.malloy", "user.malloy"]);
            expect(env.getStaleCompileErrors().get("pkg")?.message).toContain(
               "did not recompile",
            );
            const result = await run(
               "run: kept -> { select: b, n; order_by: b }",
            );
            expect(result.compactResult).toEqual([
               { b: "x", n: 1 },
               { b: "y", n: 2 },
            ]);
         },
      );

      it("keeps nothing and binds nothing when the reload is cancelled while it falls back", async () => {
         loads = spyOn(
            PackageLoadPool.prototype,
            "loadPackage",
         ).mockRejectedValue(new DatabaseBusyError("duckdb", "busy"));
         const disconnect = new AbortController();
         const gone = new Error("client disconnected");
         const proto = Object.getPrototypeOf(pkg) as {
            withdrawChangedUpstreams: (...args: unknown[]) => Promise<unknown>;
         };
         const original = proto.withdrawChangedUpstreams;
         // The cancel lands during the fallback's own reads.
         const withdraws = spyOn(
            proto,
            "withdrawChangedUpstreams",
         ).mockImplementation(async function (
            this: unknown,
            ...args: unknown[]
         ) {
            disconnect.abort(gone);
            return original.apply(this, args);
         });
         const mz = (
            pkg as unknown as {
               mz: { bindCompiled: (...args: unknown[]) => Promise<unknown> };
            }
         ).mz;
         const binds = spyOn(mz, "bindCompiled");
         try {
            await expect(
               withPackageLoadDeadline("pkg", () => pkg.reloadAllModels({}), {
                  disconnect: disconnect.signal,
               }),
            ).rejects.toBe(gone);
            expect(binds).not.toHaveBeenCalled();
         } finally {
            withdraws.mockRestore();
            binds.mockRestore();
         }
         expect(recompileWarnings()).toEqual([]);
         expect(env.getStaleCompileErrors().get("pkg")).toBeUndefined();
      });

      it("reads upstreams for a reload outside its cancel, so a cancel withdraws nothing unobserved", async () => {
         const disconnect = new AbortController();
         const signals: (AbortSignal | undefined)[] = [];
         const proto = Object.getPrototypeOf(pkg) as {
            withdrawChangedUpstreams: (...args: unknown[]) => Promise<unknown>;
         };
         const original = proto.withdrawChangedUpstreams;
         const withdraws = spyOn(
            proto,
            "withdrawChangedUpstreams",
         ).mockImplementation(async function (
            this: unknown,
            ...args: unknown[]
         ) {
            signals.push(packageLoadSignal());
            return original.apply(this, args);
         });
         try {
            await withPackageLoadDeadline(
               "pkg",
               () => pkg.reloadAllModels({}),
               {
                  disconnect: disconnect.signal,
               },
            );
         } finally {
            withdraws.mockRestore();
         }
         expect(signals.length).toBeGreaterThan(0);
         expect(signals.every((signal) => signal === undefined)).toBe(true);
      });

      it("keeps a withdrawal held when a reload is cancelled after it withdrew and before it installs", async () => {
         const disconnect = new AbortController();
         const gone = new Error("client disconnected");
         const plan = (
            pkg as unknown as {
               mz: {
                  plan: {
                     withdraw(ids: readonly string[]): void;
                     withdrawn: ReadonlySet<string>;
                     holdingWithdrawn: boolean;
                     servingPlan(): { sources: Record<string, unknown> } | null;
                  };
               };
            }
         ).mz.plan;
         const proto = Object.getPrototypeOf(pkg) as {
            withdrawChangedUpstreams: (...args: unknown[]) => Promise<unknown>;
         };
         const original = proto.withdrawChangedUpstreams;
         // The reload's refetch finds an upstream changed and withdraws its
         // stored table; then its client goes, before it installs.
         const withdraws = spyOn(
            proto,
            "withdrawChangedUpstreams",
         ).mockImplementation(async function (
            this: unknown,
            ...args: unknown[]
         ) {
            const result = await original.apply(this, args);
            const [id] = Object.keys(plan.servingPlan()!.sources);
            plan.withdraw([id]);
            disconnect.abort(gone);
            return result;
         });
         try {
            await expect(
               withPackageLoadDeadline("pkg", () => pkg.reloadAllModels({}), {
                  disconnect: disconnect.signal,
               }),
            ).rejects.toBe(gone);
         } finally {
            withdraws.mockRestore();
         }
         expect(plan.withdrawn.size).toBeGreaterThan(0);
         // Held, so a derivation before the next reload keeps it withdrawn.
         expect(plan.holdingWithdrawn).toBe(true);
      });

      it("keeps a withdrawal held when a rebind without a recompile is cancelled after its reread withdrew", async () => {
         type Plan = {
            withdraw(ids: readonly string[], unread?: readonly string[]): void;
            withdrawnUnread: ReadonlySet<string>;
            holdingWithdrawn: boolean;
            servingPlan(): { sources: Record<string, unknown> } | null;
         };
         const plan = (pkg as unknown as { mz: { plan: Plan } }).mz.plan;
         // Compiled for these entries, with one upstream withdrawn as unread:
         // the rebind skips the recompile and reads that upstream again.
         await pkg.reloadAllModels({});
         const [id] = Object.keys(plan.servingPlan()!.sources);
         plan.withdraw([], [id]);
         expect(plan.holdingWithdrawn).toBe(false);
         const disconnect = new AbortController();
         const gone = new Error("client disconnected");
         // The reread finds the upstream changed; then the client goes.
         const rereads = spyOn(
            Object.getPrototypeOf(pkg) as {
               rereadWithdrawnUpstreams: () => Promise<void>;
            },
            "rereadWithdrawnUpstreams",
         ).mockImplementation(async () => {
            plan.withdraw([id]);
            disconnect.abort(gone);
         });
         try {
            await expect(
               withPackageLoadDeadline(
                  "pkg",
                  () => pkg.reloadAllModels({}, { ifChanged: true }),
                  { disconnect: disconnect.signal },
               ),
            ).rejects.toBe(gone);
            expect(rereads).toHaveBeenCalled();
         } finally {
            rereads.mockRestore();
         }
         expect(plan.holdingWithdrawn).toBe(true);
      });

      it("rethrows the refusal when a file a kept model read changed since it compiled, so the caller answers it", async () => {
         await fs.writeFile(
            path.join(pkg.getPackagePath(), "m.malloy"),
            `${MODEL}\n-- an edit\n`,
         );
         loads = spyOn(
            PackageLoadPool.prototype,
            "loadPackage",
         ).mockRejectedValue(new DuckDBInstanceReplacingError());

         await expect(pkg.reloadAllModels({})).rejects.toBeInstanceOf(
            DuckDBInstanceReplacingError,
         );
      });

      it("rethrows any other 503, such as a failed worker pool, so the caller retries it rather than serve stale models", async () => {
         loads = spyOn(
            PackageLoadPool.prototype,
            "loadPackage",
         ).mockRejectedValue(
            new ServiceUnavailableError(
               "Package-load worker pool unavailable: worker exited",
            ),
         );

         await expect(pkg.reloadAllModels({})).rejects.toBeInstanceOf(
            ServiceUnavailableError,
         );
         expect(recompileWarnings()).toEqual([]);
         expect(env.getStaleCompileErrors().get("pkg")).toBeUndefined();
      });
   });

   it("installs the new model, and clears the warning, once the file compiles again", async () => {
      failRecompileOf("m.malloy", DROPPED);
      await pkg.reloadAllModels({});
      expect(recompileWarnings()).toHaveLength(1);
      const kept = pkg.getModel("m.malloy");
      loads!.mockRestore();
      loads = undefined;

      await pkg.reloadAllModels({});
      expect(recompileWarnings()).toEqual([]);
      expect(env.getStaleCompileErrors().has("pkg")).toBe(false);
      expect(pkg.getModel("m.malloy")).not.toBe(kept);
      expect(pkg.getModel("m.malloy")!.getCompilationError()).toBeUndefined();
   });

   it("never installs a file the author added or edited, whatever it does: a reload of the package serves it", async () => {
      // A bind recompiles only the text the load's gates passed
      // (package_rebind_gated.spec.ts), so a broken file, an edit that fails
      // the way a dropped table does, and an edit that tightens a gate all
      // serve, or are refused, through the reload that loads them.
      const before = pkg.getModel("m.malloy")!;
      await fs.writeFile(
         path.join(pkg.getPackagePath(), "broken.malloy"),
         "source: broken is duckdb.table('nope.csv')\n",
      );
      await fs.writeFile(
         path.join(pkg.getPackagePath(), "base.malloy"),
         "source: base is duckdb.table('nope.csv')\n",
      );

      expect(await pkg.reloadAllModels({})).toBe(false);

      expect(pkg.getModel("m.malloy")).toBe(before);
      expect(pkg.getModel("broken.malloy")).toBeUndefined();
      expect(
         pkg.getModel("user.malloy")!.getCompilationError(),
      ).toBeUndefined();
      expect(recompileWarnings()).toEqual([]);
      await expectRefused(
         env.getPackage(parsePackageName("pkg"), true),
         /nope\.csv/,
      );
      expect(env.getStaleCompileErrors().get("pkg")?.message).toContain(
         "nope.csv",
      );
   });

   it("serves an edit that tightens a gate once the package reloads", async () => {
      const before = await run("run: kept -> { select: b; order_by: b }");
      expect(before.compactResult).toHaveLength(2);
      await fs.writeFile(
         path.join(pkg.getPackagePath(), "m.malloy"),
         MODEL.replace(
            '#(materialize) name="kept_summary"',
            '#(authorize) false\n#(materialize) name="kept_summary"',
         ),
      );

      pkg = await env.getPackage(parsePackageName("pkg"), true);

      await expect(
         run("run: kept -> { select: b; order_by: b }"),
      ).rejects.toThrow();
   });
});
