// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { wholeSavesOf } from "../../test_helpers/models_from_saves";
import { withSteadyNames } from "../../test_helpers/steady_names";
import stated from "../address/compiler_output.json";
import { canonicalJson, digest } from "../address/digest";
import { toList } from "../compile/saves/version_to_list";
import { packageFromFolder } from "../../test_helpers/package_from_folder";
import { Package } from "./package";
import type { ListedVersion, VersionListing } from "./version_listing";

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

/** What is listed of the package in `folder` from its saves alone. */
async function listed(folder: string): Promise<ListedVersion> {
   const directory = fs.mkdtempSync(path.join(root, "saves-"));
   const duckdb = new DuckDBConnection("duckdb", ":memory:", folder);
   try {
      const saves = await wholeSavesOf(folder, directory, duckdb);
      return await Package.listVersion({
         environmentName: "env",
         packageName: path.basename(folder),
         folder,
         ...toList(directory, saves),
      });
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

describe("the listing of a version", () => {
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
      expect(listing.reports.map(({ path }) => path)).toEqual(["board.malloy"]);
      expect(listing.warnings.reports.length).toBeGreaterThan(0);
      expect(
         listing.warnings.models
            .filter(({ code }) => code === "malloynb-ignored")
            .map(({ subject }) => subject),
      ).toEqual(["notes.malloynb"]);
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
