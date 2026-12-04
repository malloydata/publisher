// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A manifest bind reads the columns of every table it binds. When that read
 * fails for a transient reason (the database had no session for it), a
 * package that already serves stored tables keeps serving them, as a
 * refresh keeps the stored tables of an upstream it could not read
 * (`upstream_unread`): the bind is not applied, so no table goes live on
 * the database that just refused a read.
 *
 * - A bind that may serve on (`serve-live`) reports `bind_failed`, keeps the
 *   previous binding, and binds again in the background with the
 *   transient-retry backoff; after the retry window it is a `/status`
 *   `loadErrors` entry with `stale`, `transient`, `attempts` and
 *   `lastError`, as any transient bind failure is.
 * - A refusable bind (a PUT of a version's manifest, a PATCH of
 *   `manifestLocation`) is refused with a 503, and the package serves what
 *   it served before, never a re-read of it.
 * - A table at an address served live now (nothing bound yet, a table unread
 *   before), and a read that fails for a reason that is not transient, bind
 *   as before: what was read serves, the rest answers live and is read again
 *   by the unread retry.
 * - The manifest bound now, named again, stays `bound`: nothing failed to
 *   land. Another manifest after a retry window ran out gets a window of its
 *   own. A refused bind's restore never holds back.
 *
 * Driven on a real Package in a real Environment over DuckDB; the read's
 * failure is injected on the connection's `DESCRIBE` of one table.
 */
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { createHash } from "crypto";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { internalErrorToHttpError, ManifestBindFailedError } from "../errors";
import { withNativeSchema } from "../test_helpers/host_manifest";
import { writePackageFiles } from "../test_helpers/temp_package";
import { unrecordedAudit } from "./access_record";
import { Environment } from "./environment";
import { packageLoadProblems } from "./environment_store";
import { parsePackageName } from "./identity";
import { QueryPrivileges } from "./model_query_request";
import type { Package } from "./package";
import { setTransientRetryPolicyForTesting } from "./transient_retry";

const MODEL = `##! experimental.persistence
source: base is duckdb.sql("SELECT 1 AS a")

#@ persist name="summary"
source: summary is base -> {
  group_by: a
  aggregate: n is count()
}
`;

/** `summary`'s total `n`: 1 live, else the stored table's `n`. */
async function total(pkg: Package): Promise<number> {
   const res = await pkg
      .getModel("m.malloy")!
      .runQuery(
         unrecordedAudit(),
         { query: "run: summary -> { aggregate: t is n.sum() }" },
         QueryPrivileges.of({ bypassFilters: true }),
      );
   return Number((res.compactResult as unknown as { t: number }[])[0].t);
}

async function eventually(what: string, check: () => Promise<boolean>) {
   const deadline = Date.now() + 15_000;
   while (!(await check())) {
      if (Date.now() > deadline) throw new Error(`never: ${what}`);
      await new Promise((resolve) => setTimeout(resolve, 25));
   }
}

type Bind = (
   pkg: Package,
   uri: string,
   recompile?: "always" | "if-changed",
   fetched?: undefined,
   onFailure?: "serve-live" | "refuse",
) => Promise<void>;

describe("a manifest bind whose read of its tables fails", () => {
   let rootDir: string;
   let env: Environment;
   let pkg: Package;
   let manifest: string;
   let id: string;
   /** The tables whose `DESCRIBE` fails, and with what. */
   const fault: { tables: string[]; error?: () => Error } = { tables: [] };
   /** `DESCRIBE`s of a faulted table attempted. */
   let attempts = 0;

   const tooManyClients = () =>
      Object.assign(new Error("sorry, too many clients already"), {
         code: "53300",
      });
   const permissionDenied = () =>
      Object.assign(new Error("permission denied for table summary_b"), {
         code: "42501",
      });

   const bindManifest = (
      recompile: "always" | "if-changed" = "if-changed",
      onFailure: "serve-live" | "refuse" = "serve-live",
   ) =>
      (env as unknown as { bindManifest: Bind }).bindManifest(
         pkg,
         manifest,
         recompile,
         undefined,
         onFailure,
      );
   const fields = () => pkg.getOperationalFields();
   const problems = () => packageLoadProblems("testEnv", env);

   /** Point the manifest at `table`; returns the digest of its bytes. */
   const writeManifest = async (
      table: string,
      extra: Record<string, unknown> = {},
   ): Promise<string> => {
      const bytes = JSON.stringify({
         builtAt: new Date().toISOString(),
         strict: false,
         entries: {
            ...extra,
            [id]: withNativeSchema(
               {
                  sourceEntityId: id,
                  sourceName: "summary",
                  physicalTableName: table,
                  connectionName: "duckdb",
               },
               [
                  { name: "a", type: "INTEGER" },
                  { name: "n", type: "BIGINT" },
               ],
            ),
         },
      });
      // Written aside and renamed over it, so a fetch never reads half of it.
      const aside = `${manifest}.${Math.random().toString(36).slice(2)}`;
      await fs.writeFile(aside, bytes);
      await fs.rename(aside, manifest);
      return createHash("sha256").update(bytes).digest("hex");
   };

   beforeEach(async () => {
      setTransientRetryPolicyForTesting({
         firstDelayMs: 50,
         maxDelayMs: 100,
         windowMs: 400,
      });
      fault.tables = [];
      fault.error = undefined;
      attempts = 0;
      rootDir = await fs.mkdtemp(
         path.join(os.tmpdir(), "publisher-bind-read-"),
      );
      const envPath = path.join(rootDir, "env");
      manifest = path.join(rootDir, "manifest.json");
      writePackageFiles(
         path.join(envPath, "pkg"),
         { "m.malloy": MODEL },
         { manifest: { name: "pkg", manifestLocation: manifest } },
      );
      env = await Environment.create("testEnv", envPath, []);
      await env.addPackage("pkg");
      pkg = await env.getPackage(parsePackageName("pkg"), false);
      const duckdb = await pkg
         .getMalloyConfig()
         .connections.lookupConnection("duckdb");
      await duckdb.runSQL(
         "CREATE OR REPLACE TABLE summary_a AS SELECT 1 AS a, 42::BIGINT AS n",
      );
      await duckdb.runSQL(
         "CREATE OR REPLACE TABLE summary_b AS SELECT 1 AS a, 43::BIGINT AS n",
      );
      await duckdb.runSQL(
         "CREATE OR REPLACE TABLE summary_c AS SELECT 1 AS a, 44::BIGINT AS n",
      );
      const conn = duckdb as unknown as {
         runSQL: (sql: string, options?: unknown) => Promise<unknown>;
      };
      const runSQL = conn.runSQL.bind(conn);
      conn.runSQL = (sql, options) => {
         if (
            fault.error &&
            /^\s*DESCRIBE\b/i.test(sql) &&
            fault.tables.some((t) => sql.includes(t))
         ) {
            attempts++;
            return Promise.reject(fault.error());
         }
         return runSQL(sql, options);
      };
      id = Object.values(pkg.getBuildPlan()?.sources ?? {})[0]!.sourceEntityId!;
   });

   afterEach(async () => {
      setTransientRetryPolicyForTesting(undefined);
      await env.closeAllConnections().catch(() => {});
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   describe("on a package that serves a binding", () => {
      let boundDigest: string;

      beforeEach(async () => {
         boundDigest = await writeManifest("summary_a");
         await bindManifest();
         expect(await total(pkg)).toBe(42);
         expect(fields().boundManifestDigest).toBe(boundDigest);
      });

      it("keeps serving the previous binding while a new manifest's table cannot be read, and binds it once it can", async () => {
         fault.tables = ["summary_b"];
         fault.error = tooManyClients;
         const nextDigest = await writeManifest("summary_b");
         await bindManifest();
         // The previous binding's stored table, not live.
         expect(await total(pkg)).toBe(42);
         expect(fields().manifestBindingStatus).toBe("bind_failed");
         expect(fields().boundManifestDigest).toBe(boundDigest);
         // Read again in the background while it fails...
         await eventually("a retry read it again", async () => attempts > 1);
         expect(await total(pkg)).toBe(42);
         // ...and bound once the read succeeds.
         fault.error = undefined;
         await eventually(
            "the retried bind serves the new table",
            async () => (await total(pkg)) === 43,
         );
         expect(fields().manifestBindingStatus).toBe("bound");
         expect(fields().boundManifestDigest).toBe(nextDigest);
         expect(problems()).toEqual([]);
      });

      it("keeps serving the bound tables when a full (PATCH) rebind cannot read them again", async () => {
         fault.tables = ["summary_a"];
         fault.error = tooManyClients;
         await bindManifest("always");
         expect(await total(pkg)).toBe(42);
         expect(fields().manifestBindingStatus).toBe("bind_failed");
         expect(fields().boundManifestDigest).toBe(boundDigest);
         fault.error = undefined;
         await eventually(
            "the retried bind lands",
            async () => fields().manifestBindingStatus === "bound",
         );
         expect(await total(pkg)).toBe(42);
         expect(problems()).toEqual([]);
      });

      it("is reported transient, still serving the previous binding, once its retry window passes", async () => {
         fault.tables = ["summary_b"];
         fault.error = tooManyClients;
         await writeManifest("summary_b");
         await bindManifest();
         await eventually(
            "the retry window passes",
            async () => problems().length > 0,
         );
         expect(problems()).toEqual([
            expect.objectContaining({
               environment: "testEnv",
               package: "pkg",
               stale: true,
               transient: true,
               attempts: expect.any(Number),
               lastError: expect.stringContaining("too many clients"),
            }),
         ]);
         expect(await total(pkg)).toBe(42);
         expect(fields().manifestBindingStatus).toBe("bind_failed");
         // Named again once the database answers: bound, and cleared.
         fault.error = undefined;
         await bindManifest();
         expect(await total(pkg)).toBe(43);
         expect(problems()).toEqual([]);
      });

      it("refuses a refusable bind with a 503, serving what it served before without reading it again", async () => {
         fault.tables = ["summary_a", "summary_b"];
         fault.error = tooManyClients;
         await writeManifest("summary_b");
         let refused: unknown;
         try {
            await bindManifest("if-changed", "refuse");
         } catch (error) {
            refused = error;
         }
         expect(refused).toBeInstanceOf(ManifestBindFailedError);
         expect(
            internalErrorToHttpError(refused as Error, { log: false }).status,
         ).toBe(503);
         expect((refused as ManifestBindFailedError).applied).toBe(false);
         expect(await total(pkg)).toBe(42);
         expect(fields().manifestBindingStatus).toBe("bound");
         expect(fields().boundManifestDigest).toBe(boundDigest);
      });

      it("keeps serving the previous binding when a storage= table's read fails transiently, before the database tier moves", async () => {
         // The destination read is stubbed: what matters is that its
         // transient failure stops the bind before the recompile applies
         // the database tier's new table.
         const mz = pkg.materialization();
         const served = spyOn(mz, "servedTableIds").mockReturnValue(
            new Set([id, "stored"]),
         );
         const read = spyOn(mz, "readStorageColumns").mockImplementation(
            async (entries) =>
               new Map(
                  Object.keys(entries).map((key) => [
                     key,
                     {
                        unread: "connection_failed" as const,
                        detail: "sorry, too many clients already",
                        transient: true as const,
                     },
                  ]),
               ),
         );
         try {
            await writeManifest("summary_b", {
               stored: {
                  sourceEntityId: "stored",
                  sourceName: "elsewhere",
                  physicalTableName: "lake_table",
                  storageDestinationName: "lake",
               },
            });
            await bindManifest();
            expect(read).toHaveBeenCalled();
            expect(await total(pkg)).toBe(42);
            expect(fields().manifestBindingStatus).toBe("bind_failed");
            expect(fields().boundManifestDigest).toBe(boundDigest);
         } finally {
            read.mockRestore();
            served.mockRestore();
         }
      });

      it("refuses a version-manifest PUT with a 503, restoring nothing and reading nothing again", async () => {
         fault.tables = ["summary_a", "summary_b"];
         fault.error = tooManyClients;
         await writeManifest("summary_b");
         let refused: unknown;
         try {
            await (
               env as unknown as {
                  bindVersionManifest(
                     loaded: Package,
                     path: string,
                     options: { refuseOnFailure?: boolean },
                  ): Promise<void>;
               }
            ).bindVersionManifest(pkg, manifest, { refuseOnFailure: true });
         } catch (error) {
            refused = error;
         }
         expect(refused).toBeInstanceOf(ManifestBindFailedError);
         const answer = internalErrorToHttpError(refused as Error, {
            log: false,
         });
         expect(answer.status).toBe(503);
         expect(answer.headers).toEqual({ "Retry-After": "5" });
         // The new table's read alone: no restore read the bound one again.
         expect(attempts).toBe(1);
         expect(pkg.getManifestLocation()).toBe(manifest);
         expect(await total(pkg)).toBe(42);
         expect(fields().manifestBindingStatus).toBe("bound");
         expect(fields().boundManifestDigest).toBe(boundDigest);
      });

      it("stays bound when the manifest bound now, named again, cannot be read again", async () => {
         // Something moved, so the rebind reads its tables again.
         const mz = pkg.materialization();
         const moved = spyOn(mz, "hasUnreadDatabaseTables").mockReturnValue(
            true,
         );
         const unchanged = spyOn(
            pkg,
            "manifestRebindUnchanged",
         ).mockReturnValue(false);
         try {
            fault.tables = ["summary_a"];
            fault.error = tooManyClients;
            await bindManifest();
            expect(attempts).toBe(1);
            expect(fields().manifestBindingStatus).toBe("bound");
            expect(fields().boundManifestDigest).toBe(boundDigest);
            // Rewritten in place with the same entries (a new builtAt): the
            // digest it reports is the new bytes', as a host confirms by.
            const rewritten = await writeManifest("summary_a");
            await bindManifest("if-changed", "refuse");
            expect(fields().manifestBindingStatus).toBe("bound");
            expect(fields().boundManifestDigest).toBe(rewritten);
            expect(await total(pkg)).toBe(42);
            // Nothing to retry.
            await new Promise((resolve) => setTimeout(resolve, 300));
            expect(attempts).toBe(2);
            expect(problems()).toEqual([]);
         } finally {
            moved.mockRestore();
            unchanged.mockRestore();
         }
      });

      it("runs out its retry window while the manifest is rewritten between retries", async () => {
         fault.tables = ["summary_b", "summary_c"];
         fault.error = tooManyClients;
         await writeManifest("summary_b");
         await bindManifest();
         // A host rewriting the manifest while every read fails: each retry
         // binds other entries, and the window still runs out.
         let flip = false;
         const writes: Promise<unknown>[] = [];
         const rewriting = setInterval(() => {
            flip = !flip;
            // On Windows a rename can lose to a retry reading the manifest
            // (EPERM); the next rewrite lands, which is all this needs.
            writes.push(
               writeManifest(flip ? "summary_c" : "summary_b").catch(() => {}),
            );
         }, 40);
         try {
            await eventually(
               "the retry window passes",
               async () => problems().length > 0,
            );
         } finally {
            clearInterval(rewriting);
            // Settled before afterEach removes the directory they write into:
            // one still writing would fail in whichever test runs next.
            await Promise.all(writes);
         }
         expect(problems()[0]).toMatchObject({ transient: true });
         expect(await total(pkg)).toBe(42);
      });

      it("gives another manifest a retry window of its own after one ran out", async () => {
         fault.tables = ["summary_b", "summary_c"];
         fault.error = tooManyClients;
         await writeManifest("summary_b");
         await bindManifest();
         await eventually(
            "the first window passes",
            async () => problems().length > 0,
         );
         const before = attempts;
         await writeManifest("summary_c");
         await bindManifest();
         await eventually(
            "the new manifest is retried",
            async () => attempts > before + 1,
         );
         fault.error = undefined;
         await eventually(
            "the new manifest binds",
            async () => (await total(pkg)) === 44,
         );
         expect(problems()).toEqual([]);
      });

      it("binds a refused bind's restore even when its read fails transiently", async () => {
         const before = pkg.materialization().bindingState();
         fault.tables = ["summary_a"];
         fault.error = tooManyClients;
         await (
            env as unknown as {
               restoreBinding(pkg: Package, before: unknown): Promise<void>;
            }
         ).restoreBinding(pkg, before);
         // Restored, its unreadable table live, never bind_failed or retried.
         expect(fields().manifestBindingStatus).toBe("bound");
         expect(fields().boundManifestDigest).toBe(boundDigest);
         expect(await total(pkg)).toBe(1);
         expect(problems()).toEqual([]);
      });

      it("binds as before when the read fails for a reason that is not transient", async () => {
         fault.tables = ["summary_b"];
         fault.error = permissionDenied;
         await writeManifest("summary_b");
         await bindManifest();
         // The new manifest bound; its unreadable table answers live.
         expect(fields().manifestBindingStatus).toBe("bound");
         expect(await total(pkg)).toBe(1);
      });
   });

   it("binds a table served live now, whose read fails transiently", async () => {
      // Bound, but its table unread (live) since the first bind.
      fault.tables = ["summary_a"];
      fault.error = permissionDenied;
      await writeManifest("summary_a");
      await bindManifest();
      expect(await total(pkg)).toBe(1);
      fault.tables = ["summary_b"];
      fault.error = tooManyClients;
      const nextDigest = await writeManifest("summary_b");
      await bindManifest();
      expect(fields().manifestBindingStatus).toBe("bound");
      expect(fields().boundManifestDigest).toBe(nextDigest);
      fault.error = undefined;
      await eventually(
         "the unread retry reads it",
         async () => (await total(pkg)) === 43,
      );
   });

   it("binds what it read on a package with nothing bound yet", async () => {
      fault.tables = ["summary_b"];
      fault.error = tooManyClients;
      await writeManifest("summary_b");
      await bindManifest();
      // Nothing to keep serving: bound, the unread table live until the
      // unread retry reads it.
      expect(fields().manifestBindingStatus).toBe("bound");
      expect(await total(pkg)).toBe(1);
      fault.error = undefined;
      await eventually(
         "the unread retry reads it",
         async () => (await total(pkg)) === 43,
      );
   });
});
