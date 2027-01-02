// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The files of a version are made again, as at an upgrade, after its BigQuery connection
 * was configured for another project: it goes on reading the project that it was
 * captured in, as it does while its files are kept. Nothing is built then,
 * and what was stored before is not used.
 */

import { MalloyConfig } from "@malloydata/malloy";
import { afterEach, beforeEach, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { answerTo } from "../../test_helpers/every_query";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { recordConnectionType } from "../connections/connection_type";
import type { StartingEnvironment } from "../environment/environment";
import type { ResourceRepository } from "../../storage/DatabaseInterface";
import { withModel } from "../package/load_package";

const FILES = {
   "users.malloy": `source: users is warehouse.table('d.users') extend {
   measure: n is count()
   #(rollup) grain=["id"]
   measure: total is id.sum()
}
#(materialize) name="stored_users"
source: stored is users -> { group_by: id }
`,
   "more.malloy": "source: more is warehouse.table('d.more')",
};
const KEY = ["env-1", "pkg", "1.0.0"] as const;
/** What each place has: `d` is what a read of the database itself finds. */
const ROWS = { p: 2, q: 1, d: 5 };

let stand: HeldServer;
/** The project that the connection is configured for. */
let project: string;
const settings = () => ({
   name: "warehouse",
   type: "bigquery",
   bigqueryConnection: { defaultProjectId: project },
});
/** What a capture asks for its tables: the DuckDB, as a connection of those settings. */
const asked = new MalloyConfig({ connections: {} });
asked.wrapConnections(() => ({
   lookupConnection: async () =>
      recordConnectionType(stand.server.warehouse, "bigquery", {
         config: settings(),
      }),
}));
beforeEach(async () => {
   project = "p";
   stand = await heldServer(undefined, () => ({
      connections: () =>
         [settings()] as ReturnType<StartingEnvironment["connections"]>,
      malloyConfig: () => asked,
   }));
   const { warehouse } = stand.server;
   const tables = (at: string, rows: number) =>
      ["users", "more"].map(
         (name) =>
            `CREATE TABLE ${at}.${name} AS SELECT * FROM range(${rows}) t(id)`,
      );
   for (const sql of [
      "CREATE SCHEMA d",
      ...tables("d", ROWS.d),
      ...(["p", "q"] as const).flatMap((name) => [
         `ATTACH ':memory:' AS ${name}`,
         `CREATE SCHEMA ${name}.d`,
         ...tables(`${name}.d`, ROWS[name]),
      ]),
   ]) {
      await warehouse.runSQL(sql);
   }
   await stand.server.publish(FILES);
});
afterEach(() => stand.close());

const rowNow = async () =>
   (await stand.server.environment.atStart().versions())[0]!;

/** Keeps the contract as a capture in `p` writes it, with the tables `held`. */
async function capturedInP(
   held: string[],
   { byHost = false, alsoInQ = [] as string[], at = "p" } = {},
) {
   const { server } = stand;
   const contract = await server.contract();
   const inProject = (at: string, tables: string[]) =>
      contract.inputs
         .filter(({ handle }) => tables.includes(handle))
         .map((input) => {
            const handle = `${at}.${input.handle}`;
            const schema = { ...(input.schema as object), tablePath: handle };
            return { ...input, handle, schema };
         });
   const inputs = [...inProject(at, held), ...inProject("q", alsoInQ)];
   expect(inputs).toHaveLength(held.length + alsoInQ.length);
   const inP = { ...contract, inputs };
   const row = await rowNow();
   await server.store.deleteVersionContract(...KEY);
   if (!byHost) {
      await server.store.putCapturedVersionContract(...KEY, {
         contentHash: row.contentHash,
         contract: JSON.stringify(inP),
      });
      return;
   }
   const folder = await server.environment.atStart().folderOf(row);
   const file = path.join(folder, "..", "contract.json");
   fs.writeFileSync(file, JSON.stringify({ schema: inP }));
   await server.store.setVersionContractLocation(...KEY, file, row.contentHash);
}

/** Starts with none of the files that the last start made, as after an upgrade. */
async function upgrade() {
   fs.rmSync(stand.directory, { recursive: true, force: true });
   fs.mkdirSync(stand.directory);
   return stand.restart();
}

/** Where the last answer of {@link rowsOf} is from. */
let servedFrom: string | null;
async function rowsOf(source: string, file = "users.malloy") {
   const { loaded } = (await stand.server.environment
      .getVersionService()!
      .getLoaded("pkg", "1.0.0"))!;
   return withModel(loaded, file, async (model) => {
      const run = `run: ${source} -> { aggregate: c is count() }`;
      const answer = (await answerTo(model!, run, {})) as {
         rows: string[];
         servedFrom: string | null;
      };
      servedFrom = answer.servedFrom;
      return JSON.parse(answer.rows[0]!).c as number;
   });
}
const handles = async () =>
   (await stand.server.environment
      .getVersionService()!
      .getLoaded("pkg", "1.0.0"))!.loaded
      .getInputContract()!
      .inputs.map(({ handle }) => handle)
      .sort();

it("is made again over the project that it was captured in", async () => {
   await capturedInP(["d.users", "d.more"]);
   const reads = spyOn(stand.server.warehouse, "fetchSchemaForTables");
   await stand.restart();
   expect(await rowsOf("users")).toBe(ROWS.p);

   project = "q";
   await stand.restart();
   expect(await rowsOf("users")).toBe(ROWS.p);
   // Each is from the contract, and the next start finds what this one made.
   expect(await upgrade()).toBe(1);
   expect(await rowsOf("users")).toBe(ROWS.p);
   expect(await handles()).toEqual(["p.d.more", "p.d.users"]);
   expect(await stand.restart()).toBe(0);

   project = "p";
   expect(await stand.restart()).toBe(0);
   expect(await upgrade()).toBe(1);
   expect(await rowsOf("users")).toBe(ROWS.p);
   expect(reads).not.toHaveBeenCalled();
}, 60_000);

/** Starts with a contract of `p` that lacks `d.more`, which was not there. */
async function startedWithout() {
   const { server } = stand;
   await capturedInP(["d.users"]);
   await server.warehouse.runSQL("ALTER TABLE d.more RENAME TO gone");
   await stand.restart();
   await server.warehouse.runSQL("ALTER TABLE d.gone RENAME TO more");
   server.forgetSchemas();
}

/** As queries of a refused file do. The first may meet a capture of the restart. */
async function tryAgain() {
   const [environmentName, packageName, versionId] = ["e1", "pkg", "1.0.0"];
   for (let i = 0; i < 2; i++) {
      await stand.held.tryNow({ environmentName, packageName, versionId });
   }
}

it("refuses a table that its contract lacks until the project is set back", async () => {
   await startedWithout();
   project = "q";
   for (const start of [() => stand.restart(), upgrade]) {
      await start();
      await tryAgain();
      expect(await rowsOf("users")).toBe(ROWS.p);
      expect(await rowsOf("stored")).toBe(ROWS.p);
      await expect(rowsOf("more", "more.malloy")).rejects.toThrow();
      expect(stand.held.all()[0]).toMatchObject({
         missing: [{ asked: "d.more", reason: "table_unreadable" }],
      });
      expect(await handles()).toEqual(["p.d.users"]);
   }

   project = "p";
   await stand.restart();
   await tryAgain();
   expect(await rowsOf("more", "more.malloy")).toBe(ROWS.d);
   expect(stand.held.all()[0]).toMatchObject({ missing: [] });
   expect(await handles()).toEqual(["d.more", "p.d.users"]);
}, 60_000);

it("reads a table that its contract lacks where the project was never edited", async () => {
   await startedWithout();
   await stand.restart();
   await tryAgain();
   expect(await rowsOf("more", "more.malloy")).toBe(ROWS.d);
   expect(await rowsOf("users")).toBe(ROWS.p);
}, 60_000);

it("stays in the new project where an earlier release moved it, and never reads two", async () => {
   await capturedInP(["d.users"], { alsoInQ: ["d.users", "d.more"] });
   project = "q";
   await upgrade();
   expect(await rowsOf("users")).toBe(ROWS.q);
   expect(await rowsOf("more", "more.malloy")).toBe(ROWS.q);

   // Without `d.more` in `p` it does not load, rather than read it in `q`.
   project = "p";
   await upgrade();
   await expect(rowsOf("users")).rejects.toThrow("is not loaded");
}, 60_000);

it("does not take the project from a contract that its host named", async () => {
   await capturedInP(["d.users", "d.more"], { byHost: true });
   await stand.restart();
   expect(await rowsOf("users")).toBe(ROWS.p);

   project = "q";
   await upgrade();
   expect(await rowsOf("users").catch(() => "refused")).not.toBe(ROWS.p);
}, 60_000);

/** The last run, and how it ended. */
async function build() {
   const { built } = await stand.server.build();
   const { environmentId, packageName } = await rowNow();
   const [run] = await (
      stand.server.store as unknown as ResourceRepository
   ).listMaterializations(environmentId, packageName);
   return { built, error: run!.error ?? null };
}
const REFUSED =
   'The BigQuery project of a connection was changed after this version was published, and the version reads "d.users" on connection "warehouse" in the project from before. Set the connection\'s project back, or publish a new version. Nothing was built, and the tables built before stay as they are.';

it("does not use a table stored before, and builds none until the project is set back", async () => {
   await capturedInP(["d.users", "d.more"]);
   await stand.restart();
   expect((await build()).built).toHaveLength(2);
   await stand.restart();
   expect(await rowsOf("stored")).toBe(ROWS.p);
   expect(servedFrom).toBe("database");

   project = "q";
   for (const start of [() => stand.restart(), upgrade]) {
      await start();
      expect(await rowsOf("stored")).toBe(ROWS.p);
      expect(servedFrom).toBeNull();
      const { built, error } = await build();
      expect(built).toEqual([]);
      expect(error).toContain("Set the connection's project back");
   }

   project = "p";
   await stand.restart();
   expect(await rowsOf("stored")).toBe(ROWS.p);
   expect(servedFrom).toBe("database");
   expect(await build()).toMatchObject({ error: null });
}, 120_000);

it("builds none either where its contract lacks another table", async () => {
   await startedWithout();
   project = "q";
   expect(await build()).toEqual({ built: [], error: REFUSED });
}, 60_000);

it("only says to publish again where the connection named no project then", async () => {
   await capturedInP(["d.users"], { at: "`{{projectId}}`" });
   await stand.restart();
   expect(await build()).toEqual({
      built: [],
      error: REFUSED.replace(
         "Set the connection's project back, or publish",
         "Publish",
      ),
   });
}, 60_000);
