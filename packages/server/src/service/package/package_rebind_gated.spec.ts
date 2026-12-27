// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A bind or a run's commit serves only the text the load gates passed. Every
 * path that moves a package's manifest without loading it again recompiles
 * through `Package.reloadAllModels`; when the package's files changed since
 * its load (a save in watch mode, which its own reload refused, say), that
 * reload installs nothing and binds the manifest over the models that serve.
 * The load's build plan and entities, which a bind never recomputes, so stay
 * the served models' own.
 *
 * The callers: `bindManifest` (a PATCH of `manifestLocation`),
 * `loadRunManifest` (a run's commit) and `rebindPackageFromStore` are
 * driven here on a real Environment. The rest
 * reach the same check through `Package.reloadAllModels` (driven directly
 * here): `bindStoreEntries` and `bindLocalStoreOrLive` (a store restore or
 * a clear), `simulateAndBind` (simulated materialization), and
 * `markVersionHostOwned` (a version, whose files never change).
 */
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { withNativeSchema } from "../../test_helpers/host_manifest";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { unrecordedAudit } from "../governance/access_record";
import { Environment } from "../environment/environment";
import { parsePackageName } from "../core/identity";
import type { FreshnessManifest } from "../materialization/domain/types";
import { QueryPrivileges } from "../query/model_query_request";
import type { Package } from "./package";

const MODEL = `##! experimental.persistence
source: base is duckdb.sql("SELECT 1 AS a")

#(materialize) name="summary"
source: summary is base -> {
  group_by: a
  aggregate: n is count()
}
`;

const COLUMNS = [
   { name: "a", type: "INTEGER" },
   { name: "n", type: "BIGINT" },
];

/** A save the load gates refuse: a field outside its source's `#(carries)`. */
const LEAK = `${MODEL}
#(carries) ["none"]
source: leaky is base extend {
   #(classification) "phi.direct_identifier"
   dimension: key is a
}
`;

/** A save the load gates pass. */
const EDIT = `${MODEL}
source: added is base
`;

/** `summary`'s total `n`: 1 live, 42 from summary_a, 7 from summary_b. */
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

const sourcesOf = (pkg: Package) =>
   (pkg.getModel("m.malloy")!.getSources() ?? []).map((s) => s.name).sort();

const entitySourcesOf = (pkg: Package) =>
   (pkg.getEntities() ?? [])
      .flatMap((m) => (m.sources ?? []).map((s) => s.name))
      .sort();

describe("a bind or commit after the package's files changed", () => {
   let rootDir: string;
   let manifest: string;
   let env: Environment;
   let pkg: Package;
   let id: string;

   const database = (table: string): FreshnessManifest => ({
      [id]: withNativeSchema(
         { tableName: table, connectionName: "duckdb" },
         COLUMNS,
      ),
   });

   const manifestText = (table: string) =>
      JSON.stringify({
         builtAt: "2026-01-01T00:00:00Z",
         strict: false,
         entries: {
            [id]: withNativeSchema(
               {
                  sourceEntityId: id,
                  sourceName: "summary",
                  physicalTableName: table,
                  connectionName: "duckdb",
               },
               COLUMNS,
            ),
         },
      });

   const save = (text: string) =>
      fs.writeFile(path.join(pkg.getPackagePath(), "m.malloy"), text);

   /** The save's own reload, as watch mode runs it: refused, so stale. */
   const refusedReload = async () => {
      await expect(
         env.getPackage(parsePackageName("pkg"), true),
      ).rejects.toThrow(/carries/);
      expect(env.getStaleCompileErrors().get("pkg")?.message).toContain(
         "carries",
      );
   };

   /** What serves is the load's model, with its plan and entities. */
   const servesTheLoad = (before: ReturnType<typeof snapshot>) => {
      expect(env.peekPackage("pkg")).toBe(pkg);
      expect(pkg.getModel("m.malloy")).toBe(before.model);
      expect(sourcesOf(pkg)).toEqual(["base", "summary"]);
      expect(pkg.getBuildPlan({ mechanism: "stored" })).toBe(before.plan);
      expect(pkg.getEntities()).toBe(before.entities);
      expect(entitySourcesOf(pkg)).toEqual(["base", "summary"]);
   };

   beforeEach(async () => {
      rootDir = await fs.realpath(
         await fs.mkdtemp(path.join(os.tmpdir(), "publisher-gated-rebind-")),
      );
      manifest = path.join(rootDir, "manifest.json");
      const envPath = path.join(rootDir, "env");
      writePackageFiles(
         path.join(envPath, "pkg"),
         { "m.malloy": MODEL },
         { manifest: { name: "pkg" } },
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
         "CREATE OR REPLACE TABLE summary_b AS SELECT 1 AS a, 7::BIGINT AS n",
      );
      id = Object.values(pkg.getBuildPlan()?.sources ?? {})[0]!.sourceEntityId!;
   });

   afterEach(async () => {
      await env?.closeAllConnections().catch(() => {});
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   const snapshot = () => ({
      model: pkg.getModel("m.malloy"),
      plan: pkg.getBuildPlan({ mechanism: "stored" }),
      entities: pkg.getEntities(),
   });

   it("a manifest PATCH after a refused save binds over the load's model, never the save, and the package stays stale", async () => {
      await save(LEAK);
      await refusedReload();
      const before = snapshot();
      await fs.writeFile(manifest, manifestText("summary_b"));

      await env.updatePackage("pkg", {
         name: "pkg",
         manifestLocation: manifest,
      });

      servesTheLoad(before);
      expect(await total(pkg)).toBe(7);
      expect(env.getStaleCompileErrors().get("pkg")?.message).toContain(
         "carries",
      );
   });

   it("a run's commit after a refused save binds over the load's model, never the save", async () => {
      await save(LEAK);
      await refusedReload();
      const before = snapshot();
      let committed = false;

      const outcome = await env.loadRunManifest({
         packageName: "pkg",
         database: database("summary_b"),
         extracts: {},
         commit: async () => {
            committed = true;
         },
      });

      expect(outcome).toEqual({ loaded: true });
      expect(committed).toBe(true);
      servesTheLoad(before);
      expect(await total(pkg)).toBe(7);
      expect(env.getStaleCompileErrors().get("pkg")?.message).toContain(
         "carries",
      );
   });

   it("a run's commit binds over the load's model when the save lands while the run builds, before its own reload", async () => {
      const before = snapshot();
      await save(LEAK);

      await env.loadRunManifest({
         packageName: "pkg",
         database: database("summary_b"),
         extracts: {},
         commit: async () => {},
      });

      servesTheLoad(before);
      expect(await total(pkg)).toBe(7);
      // The save's own reload still refuses it.
      await refusedReload();
      expect(pkg.getModel("m.malloy")).toBe(before.model);
   });

   it("a reload for a run and a rebind from the store bind over the load's model", async () => {
      await save(LEAK);
      await refusedReload();
      const before = snapshot();

      await env.loadRunManifest({
         packageName: "pkg",
         database: database("summary_a"),
         extracts: {},
         commit: async () => {},
      });
      servesTheLoad(before);
      expect(await total(pkg)).toBe(42);

      await env.rebindPackageFromStore("pkg", async () => ({
         database: database("summary_b"),
      }));
      servesTheLoad(before);
      expect(await total(pkg)).toBe(7);
   });

   it("a reload of the package directly binds over the load's model, for every other caller", async () => {
      await save(LEAK);
      const before = snapshot();

      expect(await pkg.reloadAllModels(database("summary_a"))).toBe(false);
      servesTheLoad(before);
      expect(await total(pkg)).toBe(42);

      // A clear, as a store clear or a host-owned version's goes live.
      expect(await pkg.reloadAllModels({})).toBe(false);
      servesTheLoad(before);
      expect(await total(pkg)).toBe(1);
   });

   it("a save the gates pass serves once the package reloads, not before", async () => {
      await save(EDIT);
      const before = snapshot();

      expect(await pkg.reloadAllModels(database("summary_b"))).toBe(false);
      servesTheLoad(before);

      const reloaded = await env.getPackage(parsePackageName("pkg"), true);
      expect(sourcesOf(reloaded)).toEqual(["added", "base", "summary"]);
      expect(entitySourcesOf(reloaded)).toEqual(["added", "base", "summary"]);
   });

   it("with the files unchanged, recompiles and installs as before, keeping the load's plan and entities", async () => {
      const before = snapshot();

      expect(await pkg.reloadAllModels(database("summary_b"))).toBe(true);

      expect(pkg.getModel("m.malloy")).not.toBe(before.model);
      expect(sourcesOf(pkg)).toEqual(["base", "summary"]);
      expect(pkg.getBuildPlan({ mechanism: "stored" })).toBe(before.plan);
      expect(pkg.getEntities()).toBe(before.entities);
      expect(await total(pkg)).toBe(7);
   });

   it("an edit to the listing in publisher.json is new content too", async () => {
      await fs.writeFile(
         path.join(pkg.getPackagePath(), "publisher.json"),
         JSON.stringify({ name: "pkg", queryableSources: "all" }),
      );
      const before = snapshot();

      expect(await pkg.reloadAllModels(database("summary_b"))).toBe(false);
      servesTheLoad(before);
      expect(pkg.getPackageMetadata().queryableSources ?? "declared").toBe(
         "declared",
      );
   });
});

describe("a reload after a package's notebooks changed", () => {
   const CARRIES = `##! experimental { access_modifiers }
source: base is duckdb.sql("SELECT 1 AS id, '111' AS ssn") extend {
  #(classification) "phi.direct_identifier"
  dimension: social is ssn
  #(classification) "none"
  dimension: pid is id
}
#(carries) ["none"]
source: car is base include { internal: social; public: pid }
`;
   const notebook = (query: string) => `>>>malloy
import "m.malloy"
>>>malloy
run: ${query}
`;
   const WITHIN = notebook("car -> { select: pid }");
   const PAST = notebook(
      "car extend { dimension: z is social } -> { select: z }",
   );

   let rootDir: string;
   let env: Environment;
   let pkg: Package;

   beforeEach(async () => {
      rootDir = await fs.realpath(
         await fs.mkdtemp(path.join(os.tmpdir(), "publisher-gated-notebook-")),
      );
      const envPath = path.join(rootDir, "env");
      writePackageFiles(
         path.join(envPath, "pkg"),
         { "m.malloy": CARRIES, "nb.malloynb": WITHIN },
         { manifest: { name: "pkg" } },
      );
      env = await Environment.create("testEnv", envPath, []);
      await env.addPackage("pkg");
      pkg = await env.getPackage(parsePackageName("pkg"), false);
   });

   afterEach(async () => {
      await env?.closeAllConnections().catch(() => {});
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   const write = (file: string, text: string) =>
      fs.writeFile(path.join(pkg.getPackagePath(), file), text);

   const refusedReload = () =>
      expect(env.getPackage(parsePackageName("pkg"), true)).rejects.toThrow(
         /carries/,
      );

   it("never installs a notebook cell edited past a #(carries) ceiling", async () => {
      const before = pkg.getModel("nb.malloynb");
      expect(before).toBeDefined();
      await write("nb.malloynb", PAST);
      await refusedReload();

      expect(await pkg.reloadAllModels({})).toBe(false);
      expect(pkg.getModel("nb.malloynb")).toBe(before);
   });

   it("never installs a notebook added past a #(carries) ceiling", async () => {
      await write("added.malloynb", PAST);
      await refusedReload();

      expect(await pkg.reloadAllModels({})).toBe(false);
      expect(pkg.getModel("added.malloynb")).toBeUndefined();
   });

   it("treats a removed notebook as new content, which only a reload serves", async () => {
      const before = pkg.getModel("nb.malloynb");
      await fs.rm(path.join(pkg.getPackagePath(), "nb.malloynb"));

      expect(await pkg.reloadAllModels({})).toBe(false);
      expect(pkg.getModel("nb.malloynb")).toBe(before);

      const reloaded = await env.getPackage(parsePackageName("pkg"), true);
      expect(reloaded.getModel("nb.malloynb")).toBeUndefined();
   });

   it("installs a recompile when no notebook changed", async () => {
      const before = pkg.getModel("nb.malloynb");
      expect(await pkg.reloadAllModels({})).toBe(true);
      expect(pkg.getModel("nb.malloynb")).not.toBe(before);
   });
});
