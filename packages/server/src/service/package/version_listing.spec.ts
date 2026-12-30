// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { FixedConnectionMap, MalloyConfig } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { wholeSavesOf } from "../../test_helpers/models_from_saves";
import { withSteadyNames } from "../../test_helpers/steady_names";
import stated from "../address/compiler_output.json";
import { canonicalJson, digest } from "../address/digest";
import { graphDifference } from "../compile/saves/object_graph";
import { SaveStore } from "../compile/saves/save_store";
import { listingJob, toList } from "../compile/saves/version_to_list";
import { packageFromFolder } from "../../test_helpers/package_from_folder";
import { Package } from "./package";
import { LLM_REQUIRED } from "./package_retrieval_settings";
import type {
   ListedVersion,
   ListingJob,
   VersionListing,
} from "./version_listing";

const EXAMPLES = path.resolve(import.meta.dir, "../../../../../examples");

let root: string;
beforeAll(() => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "version-listing-")),
   );
});
afterAll(() => fs.rmSync(root, { recursive: true, force: true }));

function written(name: string, files: Record<string, string>): string {
   const folder = path.join(root, name);
   for (const [file, text] of Object.entries({
      "publisher.json": JSON.stringify({ name, version: "1.0.0" }),
      ...files,
   })) {
      fs.mkdirSync(path.dirname(path.join(folder, file)), { recursive: true });
      fs.writeFileSync(path.join(folder, file), text);
   }
   return folder;
}

/** What a caller of a listing gets of it. */
const shown = ({ listing, refusals, invalidExplores }: ListedVersion) => ({
   listing,
   refusals,
   invalidExplores,
});

/**
 * Why a listing asked of a worker failed. Awaited here and not through
 * `expect(...).rejects`: under Bun 1.4.4 that waits without handing this
 * thread the worker's messages, so the answer never arrives.
 */
const refusalOf = (asked: Promise<unknown>): Promise<string> =>
   asked.then(
      () => "it listed",
      (error: Error) => error.message,
   );

/** `duckdb` as a package's connections. */
function connectionsOf(duckdb: DuckDBConnection): MalloyConfig {
   const config = new MalloyConfig({ connections: {} });
   config.wrapConnections(
      () => new FixedConnectionMap(new Map([["duckdb", duckdb]]), "duckdb"),
   );
   return config;
}

/** What a publish listed before a load worker did: here, over its own connections. */
const listedBefore = (job: ListingJob, duckdb: DuckDBConnection) =>
   Package.listVersion({
      ...toList(job),
      asPublishedBefore: connectionsOf(duckdb),
   });

/** What is listed of the package in `folder` from its saves alone. */
async function listed(
   folder: string,
   sameAsBefore = true,
): Promise<ListedVersion> {
   const directory = fs.mkdtempSync(path.join(root, "saves-"));
   const duckdb = new DuckDBConnection("duckdb", ":memory:", folder);
   try {
      const saves = await wholeSavesOf(folder, directory, duckdb);
      const get = spyOn(SaveStore.prototype, "get");
      const read = new Map<string, unknown>();
      const job = listingJob({
         environmentName: "env",
         packageName: path.basename(folder),
         folder,
         directory,
         saves,
      });
      let version;
      try {
         version = await Package.listVersion(toList(job));
         for (const [n, [key]] of get.mock.calls.entries()) {
            const got = await (get.mock.results[n]!.value as ReturnType<
               SaveStore["get"]
            >);
            if (got.found) read.set(key, got.value);
         }
      } finally {
         get.mockRestore();
      }
      // A load worker lists the same, and this thread reads no save for it.
      const reads = spyOn(SaveStore.prototype, "get");
      try {
         const worker = await Package.listOnWorker(job);
         expect(reads).not.toHaveBeenCalled();
         expect(canonicalJson(worker)).toBe(canonicalJson(shown(version)));
         // And the same bytes as a publish listed before a load worker did:
         // on this thread, over the package's own connection.
         if (sameAsBefore) {
            expect(canonicalJson(worker)).toBe(
               canonicalJson(shown(await listedBefore(job, duckdb))),
            );
         }
      } finally {
         reads.mockRestore();
      }
      // The listing writes to no model that it read.
      const store = new SaveStore(directory);
      expect(read.size).toBeGreaterThan(0);
      for (const [key, value] of read) {
         const again = await store.get(key);
         if (!again.found) throw new Error(again.reason);
         expect(graphDifference(value, again.value)).toBeUndefined();
      }
      return version;
   } finally {
      await duckdb.close();
   }
}

/** What a server lists of the same package, whose saves its load worker makes. */
async function held(folder: string): Promise<VersionListing> {
   const pkg = await packageFromFolder({
      environmentName: "env",
      packageName: path.basename(folder),
      packagePath: folder,
      connections: new Map(),
      // So that it works out what each source reads.
      versionId: "1.0.0",
   });
   try {
      const { version } = (
         pkg as unknown as { held: { version: { listing: VersionListing } } }
      ).held;
      return version.listing;
   } finally {
      await pkg.releaseConnections();
   }
}

/** As a file holds it. */
const kept = (listing: VersionListing) => JSON.parse(JSON.stringify(listing));

/** A package with a warning of each kind. */
const WARNED = {
   "index.malloy": `import "a.malloy"\nexport { a }`,
   "a.malloy": [
      `##! experimental.givens`,
      `#(pii) x`,
      `source: a is duckdb.sql("select 1 as id, 'x' as name") extend {`,
      `   measure: n is count()`,
      `   # line_chart {bogus=1}`,
      `   view: v is { group_by: name; aggregate: n }`,
      `}`,
   ].join("\n"),
   "q.malloy": [
      `##! experimental.sql_functions`,
      `import { a } from "a.malloy"`,
      'query: minus is a -> { select: less is sql_number("${id}-${id}") }',
   ].join("\n"),
   "r.malloy": `import "q.malloy"`,
   "board.malloy": [
      `## artifact { layout=grid tiles=["a -> v", "hidden -> { select: * }"] }`,
      `import "a.malloy"`,
      `source: hidden is duckdb.sql("select 2 as id")`,
   ].join("\n"),
   "notes.malloynb": `>>>markdown\n# Notes\n>>>malloy\nimport "a.malloy"\n>>>malloy\nrun: a -> v\n`,
};

const PART = {
   "good.malloy": `source: good is duckdb.sql("select 1 as id")`,
   "broken.malloy": `source: broken is`,
   "unread.malloy": `source: unread is duckdb.table('nowhere.csv')`,
};

const REFUSED = {
   "a.malloy": [
      `#(materialise) name=x`,
      `source: a is duckdb.sql("select 1 as id")`,
   ].join("\n"),
};

/** A `safe` source with a `#(carries)` ceiling over a table whose columns have no class. */
const CEILING = {
   "data/orders.csv": "id,region,brand\n1,US,Nike\n",
   "m.malloy": [
      `##! experimental { access_modifiers }`,
      `source: orders_base is duckdb.table('data/orders.csv')`,
      `#(carries) ["none"]`,
      `source: safe is orders_base include { internal: * } extend {`,
      `   #(classification) "none"`,
      `   dimension: region_name is region`,
      `}`,
   ].join("\n"),
};
const DIRECT_TILE = `safe -> { extend: { join_one: r is duckdb.table('data/orders.csv') on r.region = region_name } group_by: r.brand }`;
const reportOf = (layout: string) =>
   `##| artifact { layout="${layout}"\n  tiles=[\n    "${DIRECT_TILE}"\n  ]\n}\n|##\n\nimport "m.malloy"\n`;

describe("the listing of a version", () => {
   // AWAITS THE MAINTAINER'S DECISION. A report tile whose query needs a schema
   // that the saved model does not hold (a connection named in the tile itself,
   // `.table(...)` or `.sql(...)`) does not compile on a load worker, which has
   // each connection's name and dialect only. So a publish no longer holds such
   // a tile of a linear report to its `#(carries)` ceiling, and no longer records
   // the givens of such a tile of any report. A version listed again at a start
   // was always listed so. This pins what the branch does now; change it with
   // the decision.
   it("leaves out what only a tile's own read of a connection shows, as a start always did", async () => {
      for (const layout of ["linear", "grid"]) {
         const folder = written(`tile-${layout}`, {
            ...CEILING,
            "report.malloy": reportOf(layout),
         });
         const directory = fs.mkdtempSync(path.join(root, "saves-"));
         const duckdb = new DuckDBConnection("duckdb", ":memory:", folder);
         try {
            const job = listingJob({
               environmentName: "env",
               packageName: path.basename(folder),
               folder,
               directory,
               saves: await wholeSavesOf(folder, directory, duckdb),
            });
            const before = await listedBefore(job, duckdb);
            const now = await Package.listOnWorker(job);
            const ceiling =
               /source safe carries \[none\]; this query reads r\.brand/;
            // Before: the linear report's tile was refused; a grid's never was.
            expect(before.refusals.some((r) => ceiling.test(r))).toBe(
               layout === "linear",
            );
            expect(now.refusals).toEqual([]);
            const tileOf = ({ listing }: Pick<ListedVersion, "listing">) =>
               JSON.stringify(
                  listing.reports.find(
                     ({ path: at }) => at === "report.malloy",
                  ),
               );
            expect(tileOf(before)).toContain('"givenNames":[]');
            expect(tileOf(now)).not.toContain("givenNames");
         } finally {
            await duckdb.close();
         }
      }
   }, 120_000);

   it("judges on this thread what the package's connections and the server's settings decide", async () => {
      const folder = written("judged", {
         ...WARNED,
         "publisher.json": JSON.stringify({
            name: "judged",
            version: "1.0.0",
            retrieval: { sourceSummary: { enabled: true } },
         }),
      });
      const directory = fs.mkdtempSync(path.join(root, "saves-"));
      const duckdb = new DuckDBConnection("duckdb", ":memory:", folder);
      const judged = spyOn(
         Package as unknown as { authorSqlRefusalText: () => Promise<string> },
         "authorSqlRefusalText",
      );
      try {
         const job = listingJob({
            environmentName: "env",
            packageName: "judged",
            folder,
            directory,
            saves: await wholeSavesOf(folder, directory, duckdb),
         });
         // A start lists it, with what it needs written in the listing.
         const { listing } = await Package.listOnWorker(job);
         expect(listing.needsLlm).toBe(LLM_REQUIRED);
         expect(judged).not.toHaveBeenCalled();
         // A publish is refused here, for this server has no LLM.
         const connections = connectionsOf(duckdb);
         expect(
            await refusalOf(Package.listOnWorker(job, { connections })),
         ).toContain(LLM_REQUIRED);
         expect(judged).not.toHaveBeenCalled();
         // And with nothing to refuse, its authors' SQL is judged over them.
         const plain = written("judged-sql", WARNED);
         const plainJob = listingJob({
            environmentName: "env",
            packageName: "judged-sql",
            folder: plain,
            directory,
            saves: await wholeSavesOf(plain, directory, duckdb),
         });
         judged.mockResolvedValueOnce("q.malloy: refused here");
         const published = await Package.listOnWorker(plainJob, {
            connections,
         });
         expect(judged).toHaveBeenCalledTimes(1);
         expect(published.refusals).toEqual(["q.malloy: refused here"]);
      } finally {
         judged.mockRestore();
         await duckdb.close();
      }
   }, 120_000);

   it("fails when its worker cannot list it, and nothing lists it here", async () => {
      const folder = written("unlisted", {
         "m.malloy": 'source: one is duckdb.sql("SELECT 1 AS a")',
      });
      const directory = fs.mkdtempSync(path.join(root, "saves-"));
      const duckdb = new DuckDBConnection("duckdb", ":memory:", folder);
      const saves = await wholeSavesOf(folder, directory, duckdb).finally(() =>
         duckdb.close(),
      );
      const reads = spyOn(SaveStore.prototype, "get");
      try {
         expect(
            await refusalOf(
               Package.listOnWorker(
                  listingJob({
                     environmentName: "env",
                     packageName: "unlisted",
                     folder,
                     // No save is there.
                     directory: path.join(root, "gone"),
                     saves,
                  }),
               ),
            ),
         ).toMatch(/could not be read back/);
         expect(reads).not.toHaveBeenCalled();
      } finally {
         reads.mockRestore();
      }
   });

   for (const name of [
      "storefront",
      "governed-analytics",
      "clinical-records",
      "html-data-app",
   ]) {
      it(`is what a server that holds it lists: ${name}`, async () => {
         const folder = path.join(root, name);
         fs.cpSync(path.join(EXAMPLES, name), folder, { recursive: true });
         const { listing, refusals } = await listed(folder);
         expect(refusals).toEqual([]);
         expect(kept(listing)).toEqual(kept(await held(folder)));
      }, 120_000);
   }

   it("has each kind of warning, as a server that holds it does", async () => {
      const folder = written("warned", WARNED);
      const { listing } = await listed(folder);
      expect(kept(listing)).toEqual(kept(await held(folder)));
      expect(listing.reports.map(({ path }) => path)).toEqual([
         "board.malloy",
         "notes.malloynb",
      ]);
      expect(listing.warnings.reports.length).toBeGreaterThan(0);
      expect(listing.warnings.models.length).toBeGreaterThan(0);
      expect(listing.warnings.authorSql).toEqual([
         {
            code: "raw-sql-minus-before-argument",
            model: "q.malloy",
            severity: "warn",
            message: expect.stringMatching(/^q\.malloy, line 3: a raw SQL/),
         },
      ]);
   }, 60_000);

   it("is what this release says it writes", async () => {
      const listings = [];
      for (const [name, files] of Object.entries({
         warned: WARNED,
         refused: REFUSED,
         part: PART,
      })) {
         const { listing } = await listed(written(`output-${name}`, files));
         listings.push(withSteadyNames(listing));
      }
      const text = canonicalJson(listings);
      expect(text).not.toContain(root);
      expect(
         digest(["listings", text]),
         "This change can give a version's listing another content, so servers must list their versions again. " +
            "Write the received value into packages/server/src/service/address/compiler_output.json. " +
            'For a change that this value does not show, add a sentence to its "planChanges".',
      ).toBe(stated.listings);
   }, 60_000);

   it("has the table that only a notebook cell's own query reads", async () => {
      const folder = written("inline", {
         "b.csv": "id,name\n1,x\n",
         "notes.malloynb": `>>>malloy\nrun: duckdb.table('b.csv') -> { group_by: name }\n>>>malloy\nsource: one is duckdb.sql("select 1 as id")\n`,
      });
      const { listing } = await listed(folder);
      expect(listing.readers.map(({ handle }) => handle)).toContain("b.csv");
      expect(kept(listing)).toEqual(kept(await held(folder)));
   }, 60_000);

   it("covers the other files when one does not compile or cannot be read", async () => {
      const folder = written("part", PART);
      const { listing, refusals } = await listed(folder);
      expect(refusals).toEqual([]);
      const errors = Object.fromEntries(
         listing.entities.map(({ modelPath, error }) => [modelPath, !!error]),
      );
      expect(errors).toEqual({
         "broken.malloy": true,
         "good.malloy": false,
         "unread.malloy": true,
      });
      const { error } = listing.entities.find(
         ({ modelPath }) => modelPath === "broken.malloy",
      )!;
      expect(error).toContain("FILE: broken.malloy\nline 1: ");
      expect(JSON.stringify(listing)).not.toMatch(/file:|compile-root/);
      // It cannot be told whether one of them has a gate.
      expect(listing.mayGate).toBe(true);
   });

   it("names every reason why a publish refuses the models", async () => {
      const folder = written("refused", REFUSED);
      const { refusals } = await listed(folder);
      expect(refusals.join("\n")).toContain("materialization-near-miss");
      expect(held(folder)).rejects.toThrow(refusals[0]!);
   });
});
