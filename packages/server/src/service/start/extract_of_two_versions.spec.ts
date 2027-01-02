// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One extract in two versions, over a BigQuery table that it names without a project:
 * the first version was published while the connection named project `p-1`, the second
 * while it names `q-1`. The address of a copy is of the project that the connection names
 * now, so both versions have the same one. No version answers from a copy of a table that
 * it does not read.
 */

import type { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterEach, beforeEach, expect, it, spyOn } from "bun:test";
import {
   askedWithoutCredential,
   type BigQueryOverHttp,
   bigQueryOverHttp,
} from "../../test_helpers/bigquery_over_http";
import { answerTo } from "../../test_helpers/every_query";
import { type FileLake, fileLake } from "../../test_helpers/extract_lake";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { pollUntil } from "../../test_helpers/poll";
import { attachDuckLakeReadWrite } from "../connections/connection";
import { DUCKLAKE } from "../connections/types/ducklake";
import { inputKey } from "../model/ir/column_reads";
import { withModel } from "../package/load_package";

const ASKED = "d.`us.ers`";
const MODEL = `#(extract) into="lake.users_x"
source: users_x is bq.table('${ASKED}') -> { select: id }
#(extract) into="lake.again_x"
source: again_x is users_x -> { select: id }
`;
/** The rows of the copies that were built over each project. */
const ROWS = { "p-1": 2, "q-1": 5 };
type Project = keyof typeof ROWS;

let bigQuery: BigQueryOverHttp;
let lake: FileLake;
let stand: HeldServer;
/** The storage destination's session, which has the lake and answers from the copies. */
let session: DuckDBConnection;
let restores: (() => void)[];

const bq = (defaultProjectId: Project) =>
   ({
      name: "bq",
      type: "bigquery",
      bigqueryConnection: { defaultProjectId },
   }) as never;

beforeEach(async () => {
   bigQuery = bigQueryOverHttp(["p-1.d.us.ers", "q-1.d.us.ers"]);
   restores = [askedWithoutCredential(bigQuery.host)];
   lake = await fileLake();
   const attached = spyOn(DUCKLAKE.destination!, "attach").mockImplementation(
      async (given, alias, _, { origin }) => {
         if (origin === "storage-destination") {
            session = given;
            // The lake of files stands in for it.
            await attachDuckLakeReadWrite(
               given,
               alias,
               lake.destination.ducklakeConnection!,
            );
         } else {
            // The managed connection's own session, which reads no copy. A lake of files
            // takes one session at a time: on Windows a second cannot open its catalog.
            await given.runSQL(`ATTACH IF NOT EXISTS ':memory:' AS "${alias}"`);
         }
         await given.runSQL(`CREATE SCHEMA IF NOT EXISTS "${alias}".extracts`);
         return true;
      },
   );
   restores.push(() => attached.mockRestore());
   stand = await heldServer(undefined, undefined, [
      { ...lake.destination, managed: true } as never,
      bq("p-1"),
   ]);
   await stand.server.environment.update({
      storageDestinations: [
         {
            ...lake.destination,
            ducklakeConnection: {
               ...lake.destination.ducklakeConnection!,
               destinationSchema: "extracts",
            },
         },
      ],
   });
});
afterEach(async () => {
   for (const restore of restores) restore();
   await stand?.close();
   lake.restore();
   bigQuery.stop();
});

async function lead(project: Project) {
   const { environment } = stand.server;
   const others = environment.extractEnvironment().connections!();
   await environment.update({
      connections: [...others.filter(({ name }) => name !== "bq"), bq(project)],
   });
}

const SOURCES = ["users_x", "again_x"];
async function loaded(version: string) {
   const service = stand.server.environment.getVersionService()!;
   return (await service.getLoaded("pkg", version))!.loaded;
}

/** The address of each copy by the version's plan, once that reads `project`. */
async function addresses(version: string, project: Project) {
   const input = inputKey("bq", `${project}.${ASKED}`);
   const plan = async () => {
      const pkg = await loaded(version);
      await pkg.refreshExtracts();
      return pkg.getExtractPlan();
   };
   await pollUntil(
      async () => (await plan()).some(({ inputs }) => inputs?.includes(input)),
      20_000,
   );
   const planned = await plan();
   return SOURCES.map(
      (source) =>
         planned.find(({ target }) => target === `lake.${source}`)!
            .sourceEntityId,
   );
}

/**
 * Writes the copies at `at` as a build over `project` does, and answers their entries,
 * each project's as a generation of its own.
 */
async function build(at: string[], project: Project) {
   const generation = project === "p-1" ? 1 : 2;
   const entries: Record<string, object> = {};
   for (const [i, address] of at.entries()) {
      const table = `${address}__g${generation}`;
      const tag = JSON.stringify({ publisherExtract: { address, generation } });
      for (const sql of [
         "BEGIN TRANSACTION",
         `CALL lake.set_commit_message('malloy-publisher', 'extract ${table}', extra_info => '${tag}')`,
         `CREATE TABLE lake.extracts.${table} AS SELECT range AS id FROM range(${ROWS[project]})`,
         "COMMIT",
      ]) {
         await session.runSQL(sql);
      }
      const { rows } = await session.runSQL(
         "SELECT id FROM lake.current_snapshot()",
      );
      entries[address] = {
         sourceEntityId: address,
         sourceName: SOURCES[i],
         physicalTableName: table,
         destination: "lake",
         dataAsOf: new Date().toISOString(),
         generation,
         extract: {
            target: `lake.${SOURCES[i]}`,
            address,
            snapshot: Number(rows[0]!.id),
         },
      };
   }
   return entries;
}

/** Binds the version to `extracts`, as a server finds them by its plan. */
async function bind(versionId: string, extracts: Record<string, object>) {
   const error = await stand.held.rebind(
      { environmentName: "e1", packageName: "pkg", versionId },
      { tables: { from: "runs", tables: {}, extracts } } as never,
   );
   expect(error).toBeUndefined();
}

const ask = (version: string) =>
   Promise.all(
      SOURCES.map(async (source) =>
         withModel(await loaded(version), "m.malloy", (model) =>
            answerTo(model!, `run: ${source} -> { aggregate: n is count() }`),
         ),
      ),
   );
const rows = (project: Project) =>
   SOURCES.map(() =>
      expect.objectContaining({ rows: [`{"n":${ROWS[project]}}`] }),
   );
const REFUSED = SOURCES.map(() => ({
   refused: expect.objectContaining({
      name: "SourceRefusedError",
      message: expect.stringContaining("load-table-resolves-elsewhere"),
   }),
}));

it.each(["refuse", "follow"] as const)(
   "answers from a copy of the table that it reads alone, under %s",
   async (moves) => {
      const { server } = stand;
      await server.publish({ "m.malloy": MODEL });
      await stand.restart();
      server.environment.setTableMoves(moves);
      const ofP = await addresses("1.0.0", "p-1");
      const overP = await build(ofP, "p-1");
      await bind("1.0.0", overP);
      expect(await ask("1.0.0")).toEqual(rows("p-1"));

      await lead("q-1");
      await server.publish({ "m.malloy": MODEL }, { version: "2.0.0" });
      const ofQ = await addresses("2.0.0", "q-1");
      // Both move with the project, under either mode: the copy of the copy has the
      // address of the extract that it reads in its own.
      expect(ofQ[0]).not.toBe(ofP[0]);
      expect(ofQ[1]).not.toBe(ofP[1]);
      const overQ = await build(ofQ, "q-1");
      await bind("2.0.0", overQ);
      expect(await ask("2.0.0")).toEqual(rows("q-1"));
      const follows = moves === "follow";
      expect(await addresses("1.0.0", follows ? "q-1" : "p-1")).toEqual(ofQ);
      await bind("1.0.0", overQ);
      expect(await ask("1.0.0")).toMatchObject(follows ? rows("q-1") : REFUSED);

      await lead("p-1");
      expect(await addresses("1.0.0", "p-1")).toEqual(ofP);
      await bind("1.0.0", overP);
      expect(await ask("1.0.0")).toEqual(rows("p-1"));
   },
   90_000,
);

it.each([
   ["in double quotes", `"${ASKED}"`],
   ["with an escape", `'${ASKED.replace("u", "\\u0075")}'`],
])(
   "refuses it whatever way the text writes the name, %s",
   async (_, written) => {
      const { server } = stand;
      await server.publish({
         "m.malloy": MODEL.replace(`'${ASKED}'`, written),
      });
      await stand.restart();
      const overP = await build(await addresses("1.0.0", "p-1"), "p-1");
      await bind("1.0.0", overP);
      expect(await ask("1.0.0")).toEqual(rows("p-1"));

      await lead("q-1");
      await stand.restart();
      await bind("1.0.0", overP);
      expect(await ask("1.0.0")).toMatchObject(REFUSED);
   },
   60_000,
);
