// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Integration test: Explore Visibility.
 *
 * Drives `Package.create` through the package-load worker pool (same harness as
 * tests/component/package_worker_path.component.spec.ts) and verifies, end-to-end, the listing rule:
 *
 *   - A root `index.malloy` is the surface: it hides every other .malloy model
 *     from `listModels()` while they still compile for import/join resolution.
 *   - Within the surface, only the re-export closure (`export { … }`) is
 *     listed as sources — imported helpers stay out.
 *   - A query that joins through a hidden module still resolves.
 *   - Reports are always listed, whatever the surface.
 *   - No surface → every model is listed with the full source set
 *     (backward compatible; no within-file `export {}` curation).
 *   - Within-file curation applies only to a surface file.
 *
 * The deprecated `explores` key is pinned in the labelled block at the end.
 */
import { unrecordedAudit } from "../../src/service/access_record";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { AccessDeniedError, NotQueryableError } from "../../src/errors";
import { Package } from "../../src/service/package";
import {
   duckdbMalloyConfig,
   usePackageLoadPool,
} from "../../src/test_helpers/temp_package";
import { QueryPrivileges } from "../../src/service/model_query_request";

describe("Explore Visibility via worker pool", () => {
   let tempDir: string;
   usePackageLoadPool();

   beforeEach(() => {
      tempDir = fs.mkdtempSync(path.join(os.tmpdir(), "publisher-explores-"));
   });

   afterEach(() => {
      if (tempDir) {
         try {
            fs.rmSync(tempDir, { recursive: true, force: true });
         } catch {
            /* already gone */
         }
         tempDir = "";
      }
   });

   function writeManifest(extra: Record<string, unknown> = {}): void {
      fs.writeFileSync(
         path.join(tempDir, "publisher.json"),
         JSON.stringify({ name: "pkg", description: "test package", ...extra }),
      );
   }

   // A base module (never an explore) plus a curated surface that imports it,
   // joins through it, and re-exports only `customers`. `helper` is a second
   // local source the surface does NOT export — used to prove within-file
   // curation.
   //
   // The curated file's NAME is a parameter because "index.malloy" is no longer
   // an arbitrary choice: a root file with that name IS the discovery surface
   // when the manifest declares no `explores`. A test whose subject is the
   // uncurated default has to name the file something else, or it is testing
   // the convention instead.
   function writeLayeredModels(curatedFile = "index.malloy"): void {
      fs.writeFileSync(
         path.join(tempDir, "base.malloy"),
         `source: base_source is duckdb.sql("select 1 as id, 'x' as label")`,
      );
      fs.writeFileSync(
         path.join(tempDir, curatedFile),
         `import "base.malloy"
source: helper is duckdb.sql("select 1 as id")
source: customers is duckdb.sql("select 1 as id, 100 as amt") extend {
  join_one: b is base_source on id = b.id
  measure: total is amt.sum()
  view: v is { aggregate: total }
}
export { customers }`,
      );
      fs.writeFileSync(
         path.join(tempDir, "report.malloy"),
         `## artifact { layout="linear" title="Sales Report" tiles=[] }\n`,
      );
   }

   async function listedModelPaths(pkg: Package): Promise<string[]> {
      return (await pkg.listModels()).map((m) => m.path as string).sort();
   }

   it("a root index.malloy hides non-entry models, curates exports, keeps join-through, lists reports", async () => {
      writeManifest(); // no manifest keys: index.malloy is the surface
      writeLayeredModels();

      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         const pkg = await Package.create("env", "pkg", tempDir, malloyConfig);

         // Listing surface: only the explore, not base.malloy.
         expect(await listedModelPaths(pkg)).toEqual(["index.malloy"]);

         // Within-file curation: only the re-exported `customers`, not the
         // un-exported `helper`, and not the imported `base_source`.
         const apiModel = (await pkg.getModel("index.malloy")!.getModel()) as {
            sources?: { name?: string }[];
         };
         expect((apiModel.sources ?? []).map((s) => s.name).sort()).toEqual([
            "customers",
         ]);

         // The hidden base module still resolves: index.malloy compiled (above)
         // and a query that joins through base_source executes.
         const { result } = await pkg
            .getModel("index.malloy")!
            .runQuery(unrecordedAudit(), {
               sourceName: "customers",
               queryName: "v",
            });
         expect(result.data).toBeDefined();

         // Reports are always public regardless of the surface.
         expect(
            pkg
               .listReports()
               .filter((r) => r.layout === "linear")
               .map((r) => r.path),
         ).toEqual(["report.malloy"]);

         // The derived entry always resolves, so it can never be an invalid
         // explores entry -- getInvalidExplores has nothing to report.
         expect(pkg.getInvalidExplores()).toEqual([]);
      } finally {
         await duckdb.close();
      }
   });

   it("keeps enforcing a hidden source's authorize gate (curation ≠ access)", async () => {
      // base_source is hidden from index.malloy's listing (not re-exported),
      // but it carries its own #(access_filter) gate. Curation must not drop that
      // gate: getAuthorize reads the COMPLETE source list, not the curated view.
      writeManifest();
      fs.writeFileSync(
         path.join(tempDir, "base.malloy"),
         `##! experimental.givens

#(secure)
given:
  ID :: number

#(access_filter) id = $ID
source: base_source is duckdb.sql("select 1 as id") extend {}`,
      );
      fs.writeFileSync(
         path.join(tempDir, "index.malloy"),
         `import "base.malloy"
source: customers is duckdb.sql("select 1 as id, 100 as amt") extend {
  measure: total is amt.sum()
}
export { customers }`,
      );

      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         const pkg = await Package.create("env", "pkg", tempDir, malloyConfig);
         const model = pkg.getModel("index.malloy")!;

         // Discovery: base_source is hidden, customers is listed.
         const apiModel = (await model.getModel()) as {
            sources?: { name?: string }[];
         };
         expect((apiModel.sources ?? []).map((s) => s.name).sort()).toEqual([
            "customers",
         ]);

         // Enforcement: the hidden source's gate is still in force.
         expect(model.getAccessFilter("base_source")).toEqual(["id = $ID"]);
      } finally {
         await duckdb.close();
      }
   });

   it("lists every model and full sources when nothing curates (backward compatible)", async () => {
      writeManifest();
      // Deliberately NOT index.malloy: a package is uncurated only when it has
      // no root index.malloy.
      writeLayeredModels("surface.malloy");

      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         const pkg = await Package.create("env", "pkg", tempDir, malloyConfig);
         expect(await listedModelPaths(pkg)).toEqual([
            "base.malloy",
            "surface.malloy",
         ]);

         // Nothing curates ⇒ export{} curation off; non-exported `helper` listed.
         const apiModel = (await pkg
            .getModel("surface.malloy")!
            .getModel()) as {
            sources?: { name?: string }[];
         };
         const names = (apiModel.sources ?? []).map((s) => s.name).sort();
         expect(names).toContain("customers");
         expect(names).toContain("helper");
      } finally {
         await duckdb.close();
      }
   });

   it("lists the hidden files only when asked, marked isHidden: true", async () => {
      writeManifest(); // the root index.malloy is the surface
      writeLayeredModels();

      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         const pkg = await Package.create("env", "pkg", tempDir, malloyConfig);
         const byPath = (models: { path?: string; isHidden?: boolean }[]) =>
            Object.fromEntries(models.map((m) => [m.path, m.isHidden]));

         expect(byPath(await pkg.listModels())).toEqual({
            "index.malloy": false,
         });
         expect(
            byPath(
               await pkg.listModels({ includeHiddenFilesAndSources: true }),
            ),
         ).toEqual({ "base.malloy": true, "index.malloy": false });

         // Listing it does not open it: without the option on the query too,
         // the query route still refuses it.
         await expect(
            pkg.getModel("base.malloy")!.runQuery(unrecordedAudit(), {
               sourceName: "base_source",
               query: "run: base_source -> { select: * }",
            }),
         ).rejects.toBeInstanceOf(NotQueryableError);
      } finally {
         await duckdb.close();
      }
   });

   it("runs a hidden file and a hidden source with includeHiddenFilesAndSources, and keeps the #(authorize) lock", async () => {
      writeManifest(); // the root index.malloy is the surface
      writeLayeredModels();
      fs.writeFileSync(
         path.join(tempDir, "locked.malloy"),
         `#(authorize) false
source: locked is duckdb.sql("select 1 as id")
source: open_src is duckdb.sql("select 1 as id")`,
      );

      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         const pkg = await Package.create("env", "pkg", tempDir, malloyConfig);
         const run = (
            file: string,
            query: string,
            includeHiddenFilesAndSources: boolean,
         ) =>
            pkg
               .getModel(file)!
               .runQuery(
                  unrecordedAudit(),
                  { query, responseShape: "full" },
                  QueryPrivileges.of({ includeHiddenFilesAndSources }),
               );

         // A hidden file, and a source index.malloy doesn't export, both run.
         const hiddenFile = await run(
            "base.malloy",
            "run: base_source -> { select: * }",
            true,
         );
         expect(hiddenFile.result.data).toBeDefined();
         const hiddenSource = await run(
            "index.malloy",
            "run: helper -> { select: * }",
            true,
         );
         expect(hiddenSource.result.data).toBeDefined();
         // Without the option, the same hidden source is refused.
         await expect(
            run("index.malloy", "run: helper -> { select: * }", false),
         ).rejects.toBeInstanceOf(NotQueryableError);
         // A caller's own join to that hidden source runs too.
         const joinHelper = `source: x is customers extend {
  join_one: h is helper on id = h.id
}
run: x -> { group_by: h.id }`;
         const joined = await run("index.malloy", joinHelper, true);
         expect(joined.result.data).toBeDefined();
         await expect(
            run("index.malloy", joinHelper, false),
         ).rejects.toBeInstanceOf(NotQueryableError);
         // The option lifts curation, never the lock, and the refusal stays
         // the lock's 403 however the text reaches it: directly, through an
         // alias, or through a caller join.
         for (const query of [
            "run: locked -> { select: * }",
            `source: x is locked extend {}
run: x -> { select: * }`,
            `source: y is open_src extend {
  join_one: l is locked on id = l.id
}
run: y -> { group_by: l.id }`,
         ]) {
            await expect(
               run("locked.malloy", query, true),
            ).rejects.toBeInstanceOf(AccessDeniedError);
         }
      } finally {
         await duckdb.close();
      }
   });

   it("marks every file isHidden: false in a package with no surface", async () => {
      writeManifest();
      writeLayeredModels("surface.malloy"); // not index.malloy: no surface

      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         const pkg = await Package.create("env", "pkg", tempDir, malloyConfig);
         for (const includeHiddenFilesAndSources of [false, true]) {
            const models = await pkg.listModels({
               includeHiddenFilesAndSources,
            });
            expect(models.map((m) => [m.path, m.isHidden]).sort()).toEqual([
               ["base.malloy", false],
               ["surface.malloy", false],
            ]);
         }
      } finally {
         await duckdb.close();
      }
   });

   it("does not curate by export{} without a surface; curates once the file is the surface", async () => {
      writeManifest();
      const text = `source: public_orders is duckdb.sql("select 1 as id")
source: internal_scratch is duckdb.sql("select 1 as id")
export { public_orders }`;
      fs.writeFileSync(path.join(tempDir, "model.malloy"), text);

      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         const pkg = await Package.create("env", "pkg", tempDir, malloyConfig);
         const api = (await pkg.getModel("model.malloy")!.getModel()) as {
            sources?: { name?: string }[];
            modelInfo?: string;
         };
         let sourceNames = (api.sources ?? []).map((s) => s.name).sort();
         expect(sourceNames).toEqual(["internal_scratch", "public_orders"]);

         // The same text as index.malloy is the surface ⇒ export closure
         // only, aligned with modelInfo.
         fs.renameSync(
            path.join(tempDir, "model.malloy"),
            path.join(tempDir, "index.malloy"),
         );
         const surfaced = await Package.create(
            "env",
            "pkg",
            tempDir,
            malloyConfig,
         );
         const curated = (await surfaced
            .getModel("index.malloy")!
            .getModel()) as {
            sources?: { name?: string }[];
            modelInfo?: string;
         };
         sourceNames = (curated.sources ?? []).map((s) => s.name).sort();
         expect(sourceNames).toEqual(["public_orders"]);
         const mi = JSON.parse(curated.modelInfo ?? "{}");
         const infoNames = (mi.entries ?? [])
            .filter((e: { kind: string }) => e.kind === "source")
            .map((e: { name: string }) => e.name)
            .sort();
         expect(sourceNames).toEqual(infoNames);
      } finally {
         await duckdb.close();
      }
   });

   it("import-only barrel lists imported sources without a surface; empty once it is the surface", async () => {
      writeManifest();
      fs.writeFileSync(
         path.join(tempDir, "base.malloy"),
         `source: base_source is duckdb.sql("select 1 as id, 100 as amt") extend {
  measure: total is amt.sum()
  view: v is { aggregate: total }
}`,
      );
      fs.writeFileSync(
         path.join(tempDir, "consumer.malloy"),
         `import "base.malloy"
run: base_source -> v`,
      );

      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         const pkg = await Package.create("env", "pkg", tempDir, malloyConfig);
         const api = (await pkg.getModel("consumer.malloy")!.getModel()) as {
            sources?: { name?: string }[];
         };
         expect((api.sources ?? []).map((s) => s.name).sort()).toEqual([
            "base_source",
         ]);
         expect(pkg.emptyDiscoveryWarnings()).toEqual([]);

         fs.renameSync(
            path.join(tempDir, "consumer.malloy"),
            path.join(tempDir, "index.malloy"),
         );
         const surfaced = await Package.create(
            "env",
            "pkg",
            tempDir,
            malloyConfig,
         );
         const curated = (await surfaced
            .getModel("index.malloy")!
            .getModel()) as {
            sources?: { name?: string }[];
            modelInfo?: string;
         };
         const sourceNames = (curated.sources ?? []).map((s) => s.name).sort();
         expect(sourceNames).toEqual([]);
         const mi = JSON.parse(curated.modelInfo ?? "{}");
         const infoNames = (mi.entries ?? [])
            .filter((e: { kind: string }) => e.kind === "source")
            .map((e: { name: string }) => e.name)
            .sort();
         expect(sourceNames).toEqual(infoNames);
      } finally {
         await duckdb.close();
      }
   });

   it("direct getModel on a hidden file succeeds and uses package-wide curation", async () => {
      writeManifest();
      fs.writeFileSync(
         path.join(tempDir, "base.malloy"),
         `source: pub is duckdb.sql("select 1 as id")
source: hidden is duckdb.sql("select 2 as id")
export { pub }`,
      );
      fs.writeFileSync(
         path.join(tempDir, "index.malloy"),
         `import "base.malloy"
source: customers is duckdb.sql("select 1 as id")
export { customers }`,
      );

      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         const pkg = await Package.create("env", "pkg", tempDir, malloyConfig);
         expect(await listedModelPaths(pkg)).toEqual(["index.malloy"]);

         const hidden = (await pkg.getModel("base.malloy")!.getModel()) as {
            sources?: { name?: string }[];
         };
         expect((hidden.sources ?? []).map((s) => s.name)).toEqual(["pub"]);
      } finally {
         await duckdb.close();
      }
   });

   it("the model GET keys a renamed export by the source it declares", async () => {
      // `orders` here is base.malloy's `internal_orders`. base.malloy's own
      // `orders`, imported as `base_orders`, is not exported.
      writeManifest({});
      fs.writeFileSync(
         path.join(tempDir, "base.malloy"),
         `source: orders is duckdb.sql("select 2 as secret_id")
source: internal_orders is duckdb.sql("select 1 as id")`,
      );
      fs.writeFileSync(
         path.join(tempDir, "index.malloy"),
         `import { orders is internal_orders } from "base.malloy"
import { base_orders is orders } from "base.malloy"
export { orders }`,
      );
      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         const pkg = await Package.create("env", "pkg", tempDir, malloyConfig);
         const response = (await pkg.getModel("index.malloy")!.getModel()) as {
            modelDef?: string;
         };
         const modelDef = JSON.parse(response.modelDef ?? "{}") as {
            contents: Record<string, { sourceID?: string }>;
            sourceRegistry?: Record<string, unknown>;
         };
         const registered = Object.keys(modelDef.sourceRegistry ?? {}).map(
            (key) => key.slice(0, key.indexOf("@")),
         );
         expect(registered).toEqual(["internal_orders"]);
         expect(modelDef.contents.orders?.sourceID).toStartWith(
            "internal_orders@",
         );
         expect(Object.keys(modelDef.contents)).toEqual(["orders"]);
         expect(response.modelDef).not.toContain("secret_id");
      } finally {
         await duckdb.close();
      }
   });

   it("the model GET shows only what the surface publishes", async () => {
      // index.malloy imports base.malloy whole, so its compiled model carries
      // `hidden` too. The GET must not name it, in any field.
      writeManifest({});
      fs.writeFileSync(
         path.join(tempDir, "base.malloy"),
         `source: pub is duckdb.sql("select 1 as id")
source: hidden is duckdb.sql("select 2 as id")`,
      );
      fs.writeFileSync(
         path.join(tempDir, "index.malloy"),
         // A top-level run over the hidden source puts it in queryList too.
         `import "base.malloy"\nrun: hidden -> { group_by: id }\nexport { pub }`,
      );
      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         const pkg = await Package.create("env", "pkg", tempDir, malloyConfig);
         const index = pkg.getModel("index.malloy")!;
         const response = (await index.getModel()) as {
            modelDef?: string;
            modelInfo?: string;
            sources?: { name?: string }[];
         };
         const modelDef = JSON.parse(response.modelDef ?? "{}") as {
            contents: Record<string, unknown>;
            exports: string[];
            imports?: unknown[];
         };
         expect(Object.keys(modelDef.contents)).toEqual(["pub"]);
         expect(modelDef.exports).toEqual(["pub"]);
         // The app reads `imports`; pruning `contents` must leave it.
         expect(modelDef.imports?.length).toBe(1);
         // Searched as text, not for a quoted name: inside the JSON-encoded
         // modelDef every quote is escaped, so a quoted search never matches.
         // Covers contents, sourceRegistry (keyed name@file) and queryList.
         expect(response.modelDef).not.toContain("hidden");
         expect(response.modelInfo).not.toContain("hidden");
         expect(JSON.stringify(response.sources)).not.toContain("hidden");
         // The text runs `hidden`, so it is withheld, although the file does
         // not declare it. An import path or a comment naming it does not
         // count; a published file whose text names only what it publishes
         // keeps its text.
         const text = (file: string) =>
            fs.readFileSync(path.join(tempDir, file), "utf8");
         expect(index.showsFileText(text("index.malloy"))).toBe(false);
         expect(
            index.showsFileText(
               `import "hidden.malloy"\n// hidden is not exported\nexport { pub }`,
            ),
         ).toBe(true);

         // The hidden file is refused outright, with the query route's words.
         expect(() =>
            pkg.getModel("base.malloy")!.assertFileOnSurface(),
         ).toThrow('No queryable model "base.malloy".');

         // A surface file that declares an unexported helper keeps its
         // compiled view but not its text, which would show the helper.
         fs.writeFileSync(
            path.join(tempDir, "index.malloy"),
            `import "base.malloy"
source: helper is duckdb.sql("select 3 as id")
export { pub }`,
         );
         const withHelper = await Package.create(
            "env",
            "pkg",
            tempDir,
            malloyConfig,
         );
         expect(
            withHelper
               .getModel("index.malloy")!
               .showsFileText(text("index.malloy")),
         ).toBe(false);

         // A backticked name is one name, and a bare name may be non-ASCII:
         // split into pieces, neither matched the hidden set, and the text
         // went out naming both.
         fs.writeFileSync(
            path.join(tempDir, "index.malloy"),
            `import "base.malloy"
source: \`orders-staging\` is duckdb.sql("select 4 as id")
source: café is duckdb.sql("select 5 as id")
export { pub }`,
         );
         const quoted = await Package.create(
            "env",
            "pkg",
            tempDir,
            malloyConfig,
         );
         expect(
            quoted
               .getModel("index.malloy")!
               .showsFileText(text("index.malloy")),
         ).toBe(false);
         expect(
            quoted
               .getModel("index.malloy")!
               .showsFileText(`import "base.malloy"\nexport { pub }`),
         ).toBe(true);

         // A published source built on a hidden one, or joining one, must not
         // carry the hidden source's identity either. The join's own name is
         // part of the published field paths, so it is renamed here to prove
         // the identity, not the path, is what goes.
         fs.writeFileSync(
            path.join(tempDir, "index.malloy"),
            `import "base.malloy"
source: pub2 is hidden extend { dimension: two is 2 }
source: pub3 is pub extend { join_one: j is hidden on id = j.id }
export { pub2, pub3 }`,
         );
         const derived = await Package.create(
            "env",
            "pkg",
            tempDir,
            malloyConfig,
         );
         const derivedDef = (
            (await derived.getModel("index.malloy")!.getModel()) as {
               modelDef: string;
            }
         ).modelDef;
         const derivedContents = JSON.parse(derivedDef).contents as Record<
            string,
            { fields: Record<string, unknown>[] }
         >;
         expect(Object.keys(derivedContents).sort()).toEqual(["pub2", "pub3"]);
         expect(derivedDef).not.toContain("hidden");
         // The join also carried the hidden source's whole definition, SQL
         // included. What is left is its name and the fields reached through
         // it. (pub2 is built on `hidden`, so its own SQL is that SQL.)
         const join = derivedContents.pub3.fields.find((f) => f.join);
         expect(join).toEqual({
            type: join?.type,
            join: "one",
            name: "j",
            fields: [{ type: "number", name: "id" }],
         });
         expect(JSON.stringify(derivedContents.pub3)).not.toContain("select 2");

         // With no surface, nothing is curated.
         fs.renameSync(
            path.join(tempDir, "index.malloy"),
            path.join(tempDir, "surface.malloy"),
         );
         const open = await Package.create("env", "pkg", tempDir, malloyConfig);
         const openDef = JSON.parse(
            (
               (await open.getModel("surface.malloy")!.getModel()) as {
                  modelDef: string;
               }
            ).modelDef,
         ) as { contents: Record<string, unknown> };
         expect(Object.keys(openDef.contents).sort()).toEqual([
            "hidden",
            "pub",
            "pub2",
            "pub3",
         ]);
         expect(() =>
            open.getModel("base.malloy")!.assertFileOnSurface(),
         ).not.toThrow();
      } finally {
         await duckdb.close();
      }
   });

   it("shows a report's text when it names only what the surface serves, and its own givens", async () => {
      // A report imports a file whole, so its compiled `contents` lists every
      // imported source, but `exports` lists none of them. A name the surface
      // serves, a source built on one, and the report's own `given:` reveal
      // nothing hidden; `secret`, which index.malloy does not serve, does.
      writeManifest({});
      fs.writeFileSync(
         path.join(tempDir, "orders.malloy"),
         `source: orders is duckdb.sql("select 1 as id, 'a' as region")
source: secret is duckdb.sql("select 2 as id")`,
      );
      fs.writeFileSync(
         path.join(tempDir, "index.malloy"),
         `import "orders.malloy"\nexport { orders }`,
      );
      const files: Record<string, string> = {
         "extends.malloy": `## artifact { layout="linear" tiles=[] }
import "orders.malloy"
source: orders_tiles is orders extend { view: by_id is { group_by: id } }
`,
         "givens.malloy": `##! experimental.givens
## artifact { layout="linear" tiles=[] }
import "orders.malloy"
given:
  REGION :: string
source: orders_tiles is orders extend {
  view: by_id is { where: region = $REGION; group_by: id }
}
`,
         "names_secret.malloy": `## artifact { layout="linear" tiles=[] }
import "orders.malloy"
source: secret_tiles is secret extend { view: by_id is { group_by: id } }
`,
         "nb.malloynb": `>>>markdown
# Orders
>>>malloy
import "orders.malloy"
source: orders_tiles is orders extend { view: by_id is { group_by: id } }
>>>malloy
run: orders_tiles -> by_id
`,
         "grid.malloy": `## artifact { tiles=["secret_tiles -> by_id"] }
import "orders.malloy"
source: secret_tiles is secret extend { view: by_id is { group_by: id } }
`,
      };
      for (const [file, text] of Object.entries(files)) {
         fs.writeFileSync(path.join(tempDir, file), text);
      }
      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         const pkg = await Package.create("env", "pkg", tempDir, malloyConfig);
         const shows = (file: string) =>
            pkg.getModel(file)!.showsFileText(files[file]);
         expect(pkg.getReportLayout("extends.malloy")).toBe("linear");
         expect(shows("extends.malloy")).toBe(true);
         expect(shows("givens.malloy")).toBe(true);
         expect(shows("nb.malloynb")).toBe(true);
         expect(shows("names_secret.malloy")).toBe(false);
         // A grid report's text is always returned; its editor saves through it.
         expect(pkg.getReportLayout("grid.malloy")).toBe("grid");
         expect(shows("grid.malloy")).toBe(true);
      } finally {
         await duckdb.close();
      }
   });

   it("the model GET and the query route treat named queries like sources", async () => {
      writeManifest({});
      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         // Named queries follow the same rule. An exported one is listed and
         // runs, even when it reads a hidden source through a join; one the
         // surface declares but does not export, and one in a hidden file,
         // are neither listed nor runnable.
         fs.writeFileSync(
            path.join(tempDir, "base.malloy"),
            `source: pub is duckdb.sql("select 1 as id")
   source: hidden is duckdb.sql("select 2 as id")
   query: hidden_ids is hidden -> { group_by: id }`,
         );
         fs.writeFileSync(
            path.join(tempDir, "index.malloy"),
            `import "base.malloy"
   source: pub3 is pub extend { join_one: j is hidden on id = j.id }
   query: through_join is pub3 -> { group_by: j.id }
   query: unexported is pub3 -> { group_by: id }
   export { pub3, through_join }`,
         );
         const named = await Package.create(
            "env",
            "pkg",
            tempDir,
            malloyConfig,
         );
         const namedIndex = named.getModel("index.malloy")!;
         const namedResponse = (await namedIndex.getModel()) as {
            modelDef: string;
            modelInfo: string;
            queries?: { name?: string }[];
         };
         expect((namedResponse.queries ?? []).map((q) => q.name)).toEqual([
            "through_join",
         ]);
         for (const absent of ["unexported", "hidden_ids", "select 2"]) {
            expect(namedResponse.modelDef).not.toContain(absent);
            expect(namedResponse.modelInfo).not.toContain(absent);
         }
         const ran = await namedIndex.runQuery(unrecordedAudit(), {
            queryName: "through_join",
         });
         expect(ran.result.data).toBeDefined();
         for (const refused of ["unexported", "hidden_ids"]) {
            await expect(
               namedIndex.runQuery(unrecordedAudit(), { queryName: refused }),
            ).rejects.toThrow(NotQueryableError);
         }
      } finally {
         await duckdb.close();
      }
   });

   it("does not count a served notebook or dashboard among the models a broken surface refuses", async () => {
      writeManifest({});
      fs.mkdirSync(path.join(tempDir, "notebooks"));
      fs.mkdirSync(path.join(tempDir, "dashboards"));
      fs.writeFileSync(
         path.join(tempDir, "orders.malloy"),
         `source: orders is duckdb.sql("select 1 as id")\nexport { orders }`,
      );
      fs.writeFileSync(
         path.join(tempDir, "notebooks/nb.malloy"),
         `## artifact { layout="linear" tiles=[] }\nsource: nb is duckdb.sql("select 1 as id")\n`,
      );
      fs.writeFileSync(
         path.join(tempDir, "dashboards/d.malloy"),
         `## artifact { tiles=["dq -> v"] }\nsource: dq is duckdb.sql("select 1 as id") extend { view: v is { group_by: id } }\n`,
      );
      fs.writeFileSync(
         path.join(tempDir, "index.malloy"),
         `import "orders.malloy"\nexport { orders }`,
      );
      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         const pkg = await Package.create("env", "pkg", tempDir, malloyConfig);
         fs.writeFileSync(
            path.join(tempDir, "index.malloy"),
            `import "orders.malloy"\nexport { ordrs }`,
         );
         await pkg.reloadAllModels({});
         expect(pkg.getReportLayout("notebooks/nb.malloy")).toBe("linear");
         expect(
            pkg
               .listReports()
               .filter((r) => r.layout === "grid")
               .map((r) => r.path),
         ).toEqual(["dashboards/d.malloy"]);
         expect(pkg.brokenSurfaceWarnings()[0].message).toContain(
            "including the 1 that compiled",
         );
      } finally {
         await duckdb.close();
      }
   });

   it("explains itself when a broken index.malloy takes the whole package down", async () => {
      // `reloadAllModels` DIRECTLY, which is the narrow path this warning is
      // for: it installs a placeholder for the file that failed and does not
      // go through Environment.loadPackage, so the package keeps serving with
      // an empty surface and is never marked stale. Verified against a live
      // server: first load fails the package outright (loadErrors), and every
      // author-facing reload -- watcher, MCP reload_package, REST ?reload=true
      // -- goes through loadPackage, which keeps the last good model and
      // reports `stale: true` with the compile error. Only the materialization
      // / manifest rebind paths land here.
      writeManifest({});
      fs.writeFileSync(
         path.join(tempDir, "orders.malloy"),
         `source: orders is duckdb.sql("select 1 as id")\nexport { orders }`,
      );
      fs.writeFileSync(
         path.join(tempDir, "index.malloy"),
         `import "orders.malloy"\nexport { orders }`,
      );

      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         const pkg = await Package.create("env", "pkg", tempDir, malloyConfig);
         expect(pkg.brokenSurfaceWarnings()).toEqual([]);

         // Now break it the way an author does: a typo in the export list.
         fs.writeFileSync(
            path.join(tempDir, "index.malloy"),
            `import "orders.malloy"\nexport { ordrs }`,
         );
         await pkg.reloadAllModels({});

         const warnings = pkg.brokenSurfaceWarnings();
         expect(warnings.length).toBe(1);
         expect(warnings[0].model).toBe("index.malloy");
         // The point of the message: orders.malloy compiled fine and is still
         // refused, and nothing else in the system says why.
         expect(warnings[0].message).toContain(
            "is this package's whole discovery surface and failed to compile",
         );
         expect(warnings[0].message).toContain("including the 1 that compiled");
         // One message for the surface, not one per file on it.
         expect(warnings.length).toBe(1);
         expect(warnings[0].message).toContain("404");

         // It must ride the API, not just the log: the operator sees the 404
         // on orders.malloy, not the compile error on index.malloy.
         expect(
            (pkg.getPackageMetadata().warnings ?? []).some((w) =>
               (w.message ?? "").includes("whole discovery surface"),
            ),
         ).toBe(true);

         // Deliberately still fail-CLOSED: a typo must not expose what the
         // author curated away.
         expect(await listedModelPaths(pkg)).toEqual(["index.malloy"]);

         // And it clears on the save that compiles.
         fs.writeFileSync(
            path.join(tempDir, "index.malloy"),
            `import "orders.malloy"\nexport { orders }`,
         );
         await pkg.reloadAllModels({});
         expect(pkg.brokenSurfaceWarnings()).toEqual([]);
      } finally {
         await duckdb.close();
      }
   });

   it("reports a lost surface on an in-place reload, and only once", async () => {
      // The materialization / manifest rebind paths reload the SAME Package
      // rather than swapping in a new one, so the notice has to be raised here
      // or it is never raised: a later full reload compares against a surface
      // this reload has already cleared.
      writeManifest({});
      writeLayeredModels();

      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         const pkg = await Package.create("env", "pkg", tempDir, malloyConfig);
         const widened = () =>
            (pkg.getPackageMetadata().warnings ?? []).find((w) =>
               (w.message ?? "").includes("publishes no surface now"),
            );
         await pkg.reloadAllModels({});
         expect(widened()).toBeUndefined();

         fs.unlinkSync(path.join(tempDir, "index.malloy"));
         await pkg.reloadAllModels({});
         expect(pkg.getPackageMetadata().explores).toBeUndefined();
         expect(widened()?.message).toContain(
            'This package published "index.malloy" before the last reload',
         );

         await pkg.reloadAllModels({});
         expect(widened()).toBeUndefined();
      } finally {
         await duckdb.close();
      }
   });

   it("says nothing can be queried when index.malloy is the whole surface and exports nothing", async () => {
      writeManifest();
      fs.writeFileSync(
         path.join(tempDir, "base.malloy"),
         `source: base_source is duckdb.sql("select 1 as id")`,
      );
      fs.writeFileSync(
         path.join(tempDir, "index.malloy"),
         `import "base.malloy"\nrun: base_source -> { group_by: id }`,
      );

      const { malloyConfig, duckdb } = duckdbMalloyConfig();
      try {
         const pkg = await Package.create("env", "pkg", tempDir, malloyConfig);
         const warnings = pkg.emptyDiscoveryWarnings();
         expect(warnings.length).toBe(1);
         expect(warnings[0].message).toBe(
            `index.malloy exports nothing, so nothing in this package can be ` +
               `queried. Fix: add an export { ... } naming the sources to ` +
               `publish.`,
         );
      } finally {
         await duckdb.close();
      }
   });

   // DEPRECATED FEATURE COVERAGE — delete together with `explores` (see
   // RELEASE_NOTES deprecations). Every test above curates with a root
   // index.malloy; these pin what an explicit `explores` list still does.
   describe("deprecated: explores", () => {
      it("prefers an explicit explores over the convention, and says so", async () => {
         writeManifest({ explores: ["base.malloy"] });
         writeLayeredModels(); // index.malloy exists but is not declared

         const { malloyConfig, duckdb } = duckdbMalloyConfig();
         try {
            const pkg = await Package.create(
               "env",
               "pkg",
               tempDir,
               malloyConfig,
            );
            expect(await listedModelPaths(pkg)).toEqual(["base.malloy"]);

            // The author wrote a file the convention would have used and a key
            // that leaves it out. The key wins; nothing else would tell them.
            const warnings = pkg.getPackageMetadata().warnings ?? [];
            // Pinned as the author sees it, on the package they fetch.
            expect(warnings.map((w) => w.message)).toContain(
               `index.malloy is ignored because "explores" in publisher.json ` +
                  `doesn't list it. Fix: delete "explores" to publish what ` +
                  `index.malloy exports, or rename index.malloy (and any import of ` +
                  `it) if it isn't meant to decide what is published.`,
            );
         } finally {
            await duckdb.close();
         }
      });

      it("warns for a LISTED import-only model (blank page), not for a hidden one", async () => {
         writeManifest({ explores: ["consumer.malloy"] });
         fs.writeFileSync(
            path.join(tempDir, "base.malloy"),
            `source: base_source is duckdb.sql("select 1 as id")`,
         );
         fs.writeFileSync(
            path.join(tempDir, "consumer.malloy"),
            `import "base.malloy"\nrun: base_source -> { group_by: id }`,
         );

         const { malloyConfig, duckdb } = duckdbMalloyConfig();
         try {
            const pkg = await Package.create(
               "env",
               "pkg",
               tempDir,
               malloyConfig,
            );
            const warnings = pkg.emptyDiscoveryWarnings();
            expect(warnings.length).toBe(1);
            expect(warnings[0].model).toBe("consumer.malloy");
            // One of several possible listed files, so it takes only itself off
            // the surface, and the key it is listed in is still a remedy.
            expect(warnings[0].message).toBe(
               `consumer.malloy exports nothing, so nothing can be queried ` +
                  `through it. Fix: add an export { ... } naming the sources to ` +
                  `publish, or remove it from "explores".`,
            );
            // Advisory warnings also ride the package metadata (the QA gap:
            // exploresWarnings said none while a listed file surfaced nothing).
            expect(
               (pkg.getPackageMetadata().warnings ?? []).some(
                  (w) => w.model === "consumer.malloy",
               ),
            ).toBe(true);
            expect(pkg.formatInvalidExplores()).toBe("");

            fs.writeFileSync(
               path.join(tempDir, "consumer.malloy"),
               `import "base.malloy"\nexport { base_source }`,
            );
            await pkg.reloadAllModels({});
            expect(pkg.emptyDiscoveryWarnings()).toEqual([]);

            fs.writeFileSync(
               path.join(tempDir, "consumer.malloy"),
               `import "base.malloy"\nrun: base_source -> { group_by: id }`,
            );
            writeManifest({ explores: ["base.malloy"] });
            await pkg.reloadAllModels({});
            expect(pkg.emptyDiscoveryWarnings()).toEqual([]);
         } finally {
            await duckdb.close();
         }
      });

      it("reports a multi-file surface once, and counts only what compiled", async () => {
         // Two broken files on one surface used to produce two messages, each
         // claiming to BE the whole surface, and the collateral count included
         // hidden models that had failed to compile on their own.
         writeManifest({ explores: ["a.malloy", "b.malloy"] });
         for (const name of ["a", "b"]) {
            fs.writeFileSync(
               path.join(tempDir, `${name}.malloy`),
               `source: ${name}_src is duckdb.sql("select 1 as id")\nexport { ${name}_src }`,
            );
         }
         fs.writeFileSync(
            path.join(tempDir, "fine.malloy"),
            `source: fine is duckdb.sql("select 1 as id")\nexport { fine }`,
         );
         fs.writeFileSync(
            path.join(tempDir, "alsobroken.malloy"),
            `source: ab is duckdb.sql("select 1 as id")\nexport { ab }`,
         );

         const { malloyConfig, duckdb } = duckdbMalloyConfig();
         try {
            const pkg = await Package.create(
               "env",
               "pkg",
               tempDir,
               malloyConfig,
            );
            for (const name of ["a", "b"]) {
               fs.writeFileSync(
                  path.join(tempDir, `${name}.malloy`),
                  `source: ${name}_src is duckdb.sql("select 1 as id")\nexport { nope }`,
               );
            }
            // A hidden model broken on its own account: it was not taken down by
            // the surface, so it must not be counted as collateral.
            fs.writeFileSync(
               path.join(tempDir, "alsobroken.malloy"),
               `source: ab is duckdb.sql("select 1 as id")\nexport { nope }`,
            );
            await pkg.reloadAllModels({});

            const warnings = pkg.brokenSurfaceWarnings();
            expect(warnings.length).toBe(1);
            expect(warnings[0].message).toContain(
               "Every model on this package's discovery surface",
            );
            expect(warnings[0].message).not.toContain(
               "whole discovery surface",
            );
            // fine.malloy only: alsobroken.malloy is broken on its own.
            expect(warnings[0].message).toContain(
               "including the 1 that compiled",
            );
            // Both compile errors are named, so the author has both to fix.
            expect(warnings[0].message).toContain("a.malloy:");
            expect(warnings[0].message).toContain("b.malloy:");
         } finally {
            await duckdb.close();
         }
      });

      it("stays quiet when only PART of the surface is broken", async () => {
         // One broken file beside a working one still leaves a surface, and that
         // file's own compile error is report enough.
         writeManifest({ explores: ["good.malloy", "bad.malloy"] });
         fs.writeFileSync(
            path.join(tempDir, "good.malloy"),
            `source: good is duckdb.sql("select 1 as id")\nexport { good }`,
         );
         fs.writeFileSync(
            path.join(tempDir, "bad.malloy"),
            `source: bad is duckdb.sql("select 1 as id")\nexport { bad }`,
         );

         const { malloyConfig, duckdb } = duckdbMalloyConfig();
         try {
            const pkg = await Package.create(
               "env",
               "pkg",
               tempDir,
               malloyConfig,
            );
            fs.writeFileSync(
               path.join(tempDir, "bad.malloy"),
               `source: bad is duckdb.sql("select 1 as id")\nexport { baad }`,
            );
            await pkg.reloadAllModels({});
            expect(pkg.brokenSurfaceWarnings()).toEqual([]);
         } finally {
            await duckdb.close();
         }
      });

      it("load is fail-safe on an unknown explores path: warns, hides, does not throw", async () => {
         writeManifest({ explores: ["does-not-exist.malloy"] });
         writeLayeredModels();

         const { malloyConfig, duckdb } = duckdbMalloyConfig();
         try {
            const pkg = await Package.create(
               "env",
               "pkg",
               tempDir,
               malloyConfig,
            );
            expect(await listedModelPaths(pkg)).toEqual([]);
            expect(pkg.formatInvalidExplores()).toMatch(
               /does-not-exist\.malloy.*not found/s,
            );
            const warnings = pkg.getPackageMetadata().exploresWarnings ?? [];
            expect(warnings.length).toBe(1);
            expect(warnings[0]).toBe(
               `Invalid explores entry 'does-not-exist.malloy' in ` +
                  `publisher.json: file not found in the package. Fix: list a ` +
                  `.malloy file relative to the package root ` +
                  `(e.g. "index.malloy").`,
            );
         } finally {
            await duckdb.close();
         }
      });
   });
});
