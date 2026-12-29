// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The serve verdict on a real package load (materialization v2, D2;
 * ms2data/service#6277): a curated surface that reaches one persisted source
 * and not another, the storage mode, a bind, and the publish warning that
 * names a materialized source nothing can query.
 */
import {
   afterAll,
   afterEach,
   beforeAll,
   describe,
   expect,
   it,
   spyOn,
} from "bun:test";
import { logger } from "../../logger";
import { installSettings } from "../../test_helpers/settings_env";
import {
   loadTempPackage,
   usePackageLoadPool,
   type LoadedTempPackage,
} from "../../test_helpers/temp_package";
import {
   PackageMaterialization,
   type PackageMaterializationOwner,
} from "../materialization/package_materialization";
import { MATERIALIZATION_UNREACHABLE_CODE } from "../materialization/serve/serve_verdict";
import { recordConnectionsAsForTests } from "./connection_type";
import { boundTo } from "../../test_helpers/spec_environment";
import type { Model } from "../package/model";
import type { Package } from "../package/package";
import { contractFor } from "../../test_helpers/contract_fixture";

// The package sandbox stands in for a warehouse in these fixtures.
let restoreConnectionTypes: () => void;
beforeAll(() => {
   restoreConnectionTypes = recordConnectionsAsForTests({ duckdb: "postgres" });
});
afterAll(() => restoreConnectionTypes());

const ROWS = `duckdb.sql("select * from (values (1, 'east', 10), (2, 'west', 20)) as t(id, region, amount)")`;

const ORDERS = `##! experimental.persistence
#(materialize) name="orders_t"
source: orders is ${ROWS} -> { select: * }

#(materialize) name="staging_t"
source: staging is ${ROWS} -> { group_by: region; aggregate: total is amount.sum() }

source: orders_public is orders extend {
   measure: total is amount.sum()
   view: by_region is { group_by: region; aggregate: total }
}
`;

let loaded: LoadedTempPackage | undefined;
let restoreSettings: (() => void) | undefined;

afterEach(async () => {
   await loaded?.cleanup();
   loaded = undefined;
   restoreSettings?.();
   restoreSettings = undefined;
});

function byName<T extends { sourceName: string }>(
   verdicts: T[],
): Record<string, T> {
   return Object.fromEntries(verdicts.map((v) => [v.sourceName, v]));
}

/** What finds the entry points of `pkg`, and its models of `files`. */
function entryPointsOf(pkg: Package, files: readonly string[]) {
   const { verdicts } = pkg.materialization() as unknown as {
      verdicts: {
         host: { versionTables(): object; models(): Map<string, Model> };
         ofModels(): { index: unknown };
         buildEntryPointIndex(models: Map<string, Model>): unknown;
      };
   };
   const models = new Map(files.map((file) => [file, pkg.getModel(file)!]));
   return { verdicts, models };
}

describe("a package's serve verdicts", () => {
   usePackageLoadPool();

   it("names the persisted source a curated surface never reaches, and warns once", async () => {
      loaded = await loadTempPackage({
         "orders.malloy": ORDERS,
         "index.malloy": `import "orders.malloy"\nexport { orders_public }\n`,
      });
      const verdicts = byName(loaded.pkg.materialization().serveVerdicts());
      expect(verdicts.orders).toMatchObject({
         tier: "database",
         verdict: "awaiting_build",
      });
      expect(verdicts.staging).toMatchObject({
         verdict: "live",
         reason: "unreachable",
      });
      const warnings = (loaded.pkg.getPackageMetadata().warnings ?? []).filter(
         (w) => w.code === MATERIALIZATION_UNREACHABLE_CODE,
      );
      expect(warnings.map((w) => w.subject)).toEqual(["staging"]);
      expect(warnings[0].message).toContain("index.malloy");
      // Not an annotation finding: the surface curates it out, the #@ is fine.
      expect(
         loaded.pkg
            .annotationFindingWarnings()
            .some((w) => w.code === MATERIALIZATION_UNREACHABLE_CODE),
      ).toBe(false);
   });

   it("finds every source reached when nothing is curated", async () => {
      loaded = await loadTempPackage({ "orders.malloy": ORDERS });
      const verdicts = loaded.pkg.materialization().serveVerdicts();
      // orders_public only extends a persisted source: it has no table of
      // its own, and is served through orders' table.
      expect(verdicts.map((v) => [v.sourceName, v.verdict])).toEqual([
         ["orders", "awaiting_build"],
         ["staging", "awaiting_build"],
      ]);
      expect(
         (loaded.pkg.getPackageMetadata().warnings ?? []).some(
            (w) => w.code === MATERIALIZATION_UNREACHABLE_CODE,
         ),
      ).toBe(false);
   });

   it("reads which entry points reach a source past an empty or markdown-only notebook", async () => {
      loaded = await loadTempPackage({
         "orders.malloy": ORDERS,
         "empty.malloynb": "",
         "notes.malloynb": ">>>markdown\n# Notes\nProse only.\n",
      });
      const { verdicts, models } = entryPointsOf(loaded.pkg, [
         "orders.malloy",
         "empty.malloynb",
         "notes.malloynb",
      ]);
      // Neither notebook has a model definition. Neither may leave the whole
      // index unknown, which silences `unreachable` and the gate check: not
      // when it is read from the version's file, nor from the models that a
      // dry run has.
      expect(verdicts.ofModels().index).toBeDefined();
      expect(verdicts.buildEntryPointIndex(models)).toBeDefined();
      expect(
         loaded.pkg
            .materialization()
            .serveVerdicts()
            .map((v) => [v.sourceName, v.verdict]),
      ).toEqual([
         ["orders", "awaiting_build"],
         ["staging", "awaiting_build"],
      ]);
   });

   it("leaves which entry points reach a source unknown past a model that failed to compile", async () => {
      loaded = await loadTempPackage({
         "orders.malloy": ORDERS,
         "empty.malloynb": "",
      });
      const { verdicts, models } = entryPointsOf(loaded.pkg, [
         "orders.malloy",
         "empty.malloynb",
      ]);
      // A load refuses a model that does not compile, so stand one in: a
      // placeholder a failed reload leaves has no definition and names
      // nothing, as an empty notebook does, but carries its error.
      const placeholder = loaded.pkg.getModel("empty.malloynb")!;
      const failed = spyOn(placeholder, "getCompilationError").mockReturnValue(
         new Error("did not compile"),
      );
      const undefinedYet = spyOn(placeholder, "getModelDef").mockReturnValue(
         undefined,
      );
      try {
         // Unknown, not empty: a source it might reach is never called
         // unreachable on its account.
         expect(verdicts.buildEntryPointIndex(models)).toBeUndefined();
      } finally {
         failed.mockRestore();
         undefinedYet.mockRestore();
      }
      expect(verdicts.buildEntryPointIndex(models)).toBeDefined();
      // The same of a version whose file has no model of a file of it.
      const { host } = verdicts;
      const tables = host.versionTables();
      const unread = spyOn(host, "versionTables").mockReturnValue({
         ...tables,
         readable: () => false,
      });
      try {
         expect(verdicts.ofModels().index).toBeUndefined();
      } finally {
         unread.mockRestore();
      }
   });

   it("reaches a source only an exported query-source or join reads", async () => {
      loaded = await loadTempPackage({
         "orders.malloy": ORDERS,
         "index.malloy": `import "orders.malloy"
source: by_region is staging -> { group_by: region; aggregate: t is total.sum() }
source: joined is ${ROWS} extend {
   join_one: o is orders on o.id = id
}
export { by_region, joined }
`,
      });
      const verdicts = byName(loaded.pkg.materialization().serveVerdicts());
      expect(verdicts.staging.verdict).toBe("awaiting_build");
      expect(verdicts.orders.verdict).toBe("awaiting_build");
   });

   it("reaches a source only a published named query reads", async () => {
      loaded = await loadTempPackage({
         "orders.malloy": ORDERS,
         "index.malloy": `import "orders.malloy"
query: top_regions is staging -> { group_by: region; aggregate: t is total.sum() }
export { orders_public, top_regions }
`,
      });
      const verdicts = byName(loaded.pkg.materialization().serveVerdicts());
      expect(verdicts.staging.verdict).toBe("awaiting_build");
      expect(
         (loaded.pkg.getPackageMetadata().warnings ?? []).some(
            (w) => w.code === MATERIALIZATION_UNREACHABLE_CODE,
         ),
      ).toBe(false);
   });

   describe("under a row-level gate, as routing judges a query's entry point", () => {
      const GATED = `##! experimental { persistence givens }
given: ROLE :: string[]

#(materialize) name="orders_t"
source: orders is ${ROWS} -> { select: * }

#(authorize) 'finance' in $ROLE
source: secure_orders is orders -> { select: * }
`;

      // g-mixed (question 14): an ungated table read only through gated
      // entry points is a G3 table: the gate is grafted on the answer, so
      // the verdict is that it serves.
      it("serves a stored source holding only ungated rows when every published entry point over it is gated (g-mixed)", async () => {
         restoreSettings = installSettings({
            env: {},
         }).restore;
         loaded = await loadTempPackage({
            "orders.malloy": GATED,
            "index.malloy": `import "orders.malloy"\nexport { secure_orders }\n`,
         });
         expect(
            byName(loaded.pkg.materialization().serveVerdicts()).orders,
         ).toMatchObject({
            tier: "database",
            verdict: "awaiting_build",
         });
      });

      it("serves it under G3 when the gated entry point shares its table, as an extension that inherits the annotation does", async () => {
         restoreSettings = installSettings({
            env: {},
         }).restore;
         // `secure_orders` inherits `#(materialize)` and stores into the same
         // table under its own lock: plan admits that table past it.
         loaded = await loadTempPackage({
            "orders.malloy": GATED.replace(
               "source: secure_orders is orders -> { select: * }",
               "source: secure_orders is orders extend {}",
            ),
            "index.malloy": `import "orders.malloy"\nexport { secure_orders }\n`,
         });
         expect(
            byName(loaded.pkg.materialization().serveVerdicts()).orders,
         ).toMatchObject({
            tier: "database",
            verdict: "awaiting_build",
         });
      });

      it("serves it when the only entry point is a named query over a gated source written inline (g-mixed)", async () => {
         restoreSettings = installSettings({
            env: {},
         }).restore;
         // The query's run target extends the gated source in place, so it
         // has no name of its own: its gate is the one it inherits, as the
         // router's walk finds it.
         loaded = await loadTempPackage({
            "orders.malloy": GATED,
            "index.malloy": `import "orders.malloy"
query: by_one is secure_orders extend { dimension: one is 1 } -> { group_by: one }
export { by_one }
`,
         });
         expect(
            byName(loaded.pkg.materialization().serveVerdicts()).orders,
         ).toMatchObject({
            tier: "database",
            verdict: "awaiting_build",
         });
      });

      it("serves it when an ungated entry point reaches it too", async () => {
         restoreSettings = installSettings({
            env: {},
         }).restore;
         // Nothing curated: `orders` itself is queryable, with no gate.
         loaded = await loadTempPackage({ "orders.malloy": GATED });
         expect(
            byName(loaded.pkg.materialization().serveVerdicts()).orders.verdict,
         ).toBe("awaiting_build");
      });
   });

   it("codes the warning for a persisted source a compile-time gate refuses", async () => {
      // A given read inside the persisted query: the gate refuses the source.
      loaded = await loadTempPackage({
         "orders.malloy": `##! experimental { persistence givens }
given: REGION :: string

#(materialize) name="orders_t"
source: orders is ${ROWS} -> { select: * ; where: region = $REGION }
`,
      });
      const warnings = loaded.pkg.getPackageMetadata().warnings ?? [];
      // `#(materialize)` on a source is `#(materialize)`'s synonym.
      const refused = warnings.filter(
         (w) => w.code === "materialize-not-built",
      );
      expect(refused).toHaveLength(1);
      expect(refused[0]).toMatchObject({
         subject: "orders",
         severity: "warn",
         reason: "reads_given",
      });
   });

   // GET …/status reads the verdicts on every poll, so a read of them takes no
   // model from disk.
   it("reads the verdicts with no model, however often they are read", async () => {
      loaded = await loadTempPackage({
         "orders.malloy": ORDERS,
         "index.malloy": `import "orders.malloy"\nexport { orders_public }\n`,
      });
      const { verdicts } = entryPointsOf(loaded.pkg, []);
      const models = spyOn(verdicts.host, "models");
      try {
         const first = loaded.pkg.materialization().serveVerdicts();
         expect(first.map((v) => v.sourceName)).toEqual(["orders", "staging"]);
         for (let i = 0; i < 3; i++) {
            expect(loaded.pkg.materialization().serveVerdicts()).toEqual(first);
         }
         expect(models).not.toHaveBeenCalled();
      } finally {
         models.mockRestore();
      }
   });

   it("follows a bind: a database source serves once its table is bound", async () => {
      loaded = await loadTempPackage({ "orders.malloy": ORDERS });
      const plan = loaded.pkg.getBuildPlan();
      const orders = Object.values(plan?.sources ?? {}).find(
         (s) => s.name === "orders",
      );
      expect(orders).toBeDefined();
      const duckdb = await loaded.pkg.getMalloyConnection("duckdb");
      await duckdb.runSQL(
         "CREATE TABLE orders_t AS SELECT 1 AS id, 'east' AS region, 10 AS amount",
      );
      const bound = await boundTo(loaded.pkg, {
         [orders!.sourceEntityId]: {
            tableName: "orders_t",
            connectionName: "duckdb",
            contract: contractFor(),
         },
      });
      const verdicts = byName(bound.materialization().serveVerdicts());
      expect(verdicts.orders.verdict).toBe("serves");
      expect(verdicts.staging.verdict).toBe("awaiting_build");
   });
});

describe("a serve verdict that cannot be computed", () => {
   // Reporting only: the dry run, the package read and the status poll all
   // carry verdicts, and none of them may fail because one could not be made.
   it("degrades to none instead of throwing", async () => {
      const broken = {
         servedStorageSourceNames: () => {
            throw new Error("boom");
         },
      };
      const materialization = new PackageMaterialization({
         models: () => new Map([["m.malloy", broken]]),
         packageName: () => "pkg",
      } as unknown as PackageMaterializationOwner);
      materialization.plan.buildPlan = { graphs: [], sources: {} };
      const warn = spyOn(logger, "warn");
      try {
         expect(materialization.serveVerdicts()).toEqual([]);
         // The computation ran and threw, rather than returning early.
         expect(warn).toHaveBeenCalledWith(
            "Could not compute serve verdicts",
            expect.anything(),
         );
      } finally {
         warn.mockRestore();
      }
      expect(materialization.verdictWarnings()).toEqual([]);
      expect(await materialization.previewServeVerdicts()).toEqual([]);
   });
});

describe("the deployment facts (P13) on the memoized path-report verdicts", () => {
   usePackageLoadPool();

   it("re-reads a fact that changes under a loaded package, with no reload", async () => {
      loaded = await loadTempPackage({ "orders.malloy": ORDERS });
      let canHold: boolean | undefined = true;
      loaded.pkg.materialization().setDeploymentFacts({
         connectionCanHoldTable: () => canHold,
      });
      const materialization = loaded.pkg.materialization();
      const reasons = () =>
         [...(materialization.verdicts.tableCatalog().sourceVerdicts ?? [])]
            .filter(([, v]) => v.sourceName === "orders")
            .map(([, v]) => v.reason);

      expect(reasons()).toEqual([]);
      // The connection's type changes under the package: the memo must not
      // keep answering from before.
      canHold = false;
      expect(reasons()).toEqual(["connection_cannot_hold_table"]);
      canHold = true;
      expect(reasons()).toEqual([]);
   });
});
