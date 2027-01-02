// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What the lists of models and reports, a report by itself and the tools over them
 * say of a file that does not compile: the message, redacted like any other.
 */

import { afterEach, describe, expect, it } from "bun:test";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import { ReportController } from "../../controller/report.controller";
import { initializeMcpServer } from "../../mcp/server";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { editVersion } from "../../test_helpers/left_out";
import { mcpServicesFor } from "../../test_helpers/mcp_services";
import { toApiEntities } from "../entities/to_api";
import { Package } from "../package/package";

const GOOD = `source: orders is warehouse.table('orders') extend { measure: n is count() }`;
const broken = (text: string) =>
   text.replace(
      "{ measure",
      "{ where: no_such_field != 'https://acct.blob.core.windows.net/c/x.parquet?sv=1&sig=FAKESIG123' and id2 != 'postgres://u:FAKEPW9@h/db' measure",
   );
const report = (body: string) =>
   `## artifact { layout=grid }\n${body}\n# label="x"\nquery: q is orders -> { aggregate: n }`;
const REPORTS = ["grid.malloy", "notes.malloynb"];
const FILES = {
   "a.malloy": GOOD,
   "b.malloy": GOOD,
   "grid.malloy": report(GOOD),
   "notes.malloynb": `>>>markdown\n# Notes\n>>>malloy\n${GOOD}\n>>>malloy\nrun: orders -> { aggregate: n }`,
};

/** The message says which field is not known, and holds no credential. */
function isMasked(said: unknown) {
   const text = JSON.stringify(said);
   expect(text).toContain("no_such_field");
   expect(text).toContain("postgres://u:***@h/db");
   expect(text).not.toMatch(/FAKESIG123|FAKEPW9/);
}

/** Everything that lists or answers a broken file of `pkg`. */
async function allMasked(pkg: Package) {
   const models = await pkg.listModels({ includeHiddenFilesAndSources: true });
   isMasked(models.find((model) => model.path === "a.malloy")!.error);
   expect(models.find((model) => model.path === "b.malloy")!.error).toBe(
      undefined,
   );
   for (const entities of [
      pkg.getEntities()!,
      await pkg.getSurfaceEntities(),
   ]) {
      const failed = entities.filter((model) => model.error !== undefined);
      expect(failed.map((model) => model.modelPath)).toContain("a.malloy");
      for (const { error } of failed) isMasked(error);
   }
   const store = {
      getEnvironment: async () => ({ getPackage: async () => pkg }),
      storageManager: {},
   };
   const controller = new ReportController(store as never);
   const listed = await controller.listReports("e", "p");
   expect(listed.map((each) => each.path).sort()).toEqual(REPORTS);
   for (const each of listed) isMasked(each.error);
   for (const name of REPORTS) {
      isMasked((await controller.getReport("e", "p", name)).error);
   }

   const server = initializeMcpServer(mcpServicesFor(store));
   const [to, from] = InMemoryTransport.createLinkedPair();
   await server.connect(from);
   const client = new Client({ name: "spec", version: "0.0.0" });
   await client.connect(to);
   const call = (name: string, more: object = {}) =>
      client.callTool({
         name,
         arguments: { environmentName: "e", packageName: "p", ...more },
      });
   const told = await call("list_reports");
   const [{ resource }] = told.content as { resource: { text: string } }[];
   const { reports } = JSON.parse(resource.text);
   expect(reports).toHaveLength(REPORTS.length);
   for (const each of reports) isMasked(each.error);
   for (const name of REPORTS)
      isMasked(await call("show_report", { path: name }));
   await client.close();
}

describe("a file that does not compile", () => {
   let stand: HeldServer;
   afterEach(() => stand.close());

   it("is told of with its message redacted, wherever it is listed", async () => {
      stand = await heldServer();
      await stand.server.publish(FILES);
      await editVersion(stand, {
         "a.malloy": broken,
         "grid.malloy": broken,
         "notes.malloynb": broken,
      });
      const pkg = await stand.server.loaded();
      await allMasked(pkg);
      const warning = {
         model: "a.malloy",
         message: "no_such_field in postgres://u:FAKEPW9@h/db",
      };
      Object.assign(pkg, { renderTagWarnings: [warning] });
      isMasked(pkg.getPackageMetadata().warnings);
   }, 90_000);
});

it("redacts it in the entities that a listing is made of", () => {
   const [model] = toApiEntities([
      {
         modelFilePath: "a.malloy",
         compileStatus: "FAILED",
         errorMessage: "no_such_field in postgres://u:FAKEPW9@h/db",
      } as never,
   ]);
   isMasked(model!.error);
});

it("redacts it in the list of a copy whose models are in memory", async () => {
   const error = new Error("no_such_field in postgres://u:FAKEPW9@h/db");
   const listed = await Package.prototype.listModels.call({
      exploreSet: () => null,
      isListedModelPath: () => true,
      modelPaths: () => ["a.malloy", "old.malloynb"],
      models: new Map([
         [
            "a.malloy",
            { getType: () => "model", getCompilationError: () => error },
         ],
         [
            "old.malloynb",
            {
               getType: () => "notebook",
               getModel: async () => {
                  throw error;
               },
            },
         ],
      ]),
   } as never);
   expect(listed).toHaveLength(2);
   for (const each of listed) isMasked(each.error);
});

it.each([
   ["a version that is held", true],
   ["a copy whose models are in memory", false],
])("redacts why nothing of the surface is exposed, in %s", (_, isHeld) => {
   const message = "no_such_field in postgres://u:FAKEPW9@h/db";
   const pkg = {
      ...(isHeld && {
         held: {
            version: {
               listing: {
                  warnings: { brokenSurface: [{ model: "a.malloy", message }] },
               },
            },
         },
      }),
      exploreSet: () => new Set(["a.malloy"]),
      isServedReport: () => false,
      models: new Map([
         ["a.malloy", { getCompilationError: () => new Error(message) }],
      ]),
   };
   isMasked(Package.prototype.brokenSurfaceWarnings.call(pkg as never));
});
