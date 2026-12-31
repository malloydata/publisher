// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** The checks of a real environment's connection, over a real DuckDB. */

import {
   afterAll,
   afterEach,
   beforeAll,
   beforeEach,
   expect,
   it,
} from "bun:test";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { buildEnvironmentMalloyConfig } from "../connections/connection";
import { Environment } from "../environment/environment";
import {
   CONTRACT_FORMAT_VERSION,
   type VersionContract,
} from "../inputs/contract";
import { installSettings } from "../../test_helpers/settings_env";
import { liveChecks } from "./live_checks";

const VERSION = { environmentId: "e1", packageName: "p", versionId: "1.0.0" };
const CONTRACT: VersionContract = {
   formatVersion: CONTRACT_FORMAT_VERSION,
   capturedAt: "2026-01-01T00:00:00.000Z",
   capturedBy: { publisher: "0.31.0" } as VersionContract["capturedBy"],
   inputs: [
      {
         connectionName: "wh",
         handle: "t",
         kind: "table",
         origin: "inferred",
         columns: [
            {
               name: "id",
               type: "number",
               numberKind: "integer",
               nativeType: "INTEGER",
            },
         ],
         schema: {
            type: "table",
            dialect: "duckdb",
            tablePath: "t",
            fields: [],
         },
      },
   ],
};

let restore: () => void;
beforeAll(() => {
   ({ restore } = installSettings({
      env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
   }));
});
afterAll(() => restore());

let root: string;
let environment: Environment;
let made: Awaited<ReturnType<typeof liveChecks>>;

/** The connection, over a database that holds `t` with a column of `type`. */
const to = (type: string) =>
   ({
      name: "wh",
      type: "duckdb",
      duckdbConnection: {
         setupSQL: `CREATE OR REPLACE TABLE t AS SELECT 1::${type} AS id`,
      },
   }) as const;

beforeEach(async () => {
   root = fs.mkdtempSync(path.join(os.tmpdir(), "publisher-checks-"));
   environment = await Environment.create("shop", root, [
      to("INTEGER") as never,
   ]);
   environment.catalogId = () => VERSION.environmentId;
   made = await liveChecks(
      {
         listInputObservations: async () => [],
         putInputObservations: async () => {},
      },
      () => [environment],
   );
});

afterEach(async () => {
   await environment.closeAllConnections();
   fs.rmSync(root, { recursive: true, force: true });
});

const connectionOf = async () => new DuckDBConnection("wh", ":memory:");
const standing = async () =>
   (await made.checks.check(VERSION, connectionOf))?.map(({ state }) => state);

it("checks a held version by the connection of its environment, until it is released", async () => {
   expect(await standing()).toBeUndefined();
   made.held.hold(VERSION, CONTRACT);
   expect(await standing()).toEqual(["bound"]);
   made.held.release(VERSION);
   expect(await standing()).toBeUndefined();
});

it("judges by the settings of the moment, and says when they were edited", async () => {
   made.held.hold(VERSION, CONTRACT);
   const { settings } = environment.checkedConnections();
   const { editedAt } = settings("wh")!;
   await Bun.sleep(2);
   environment.updateConnections(
      buildEnvironmentMalloyConfig([to("VARCHAR")], root),
   );
   expect(settings("wh")!.editedAt > editedAt).toBe(true);
   expect(settings("other")).toBeUndefined();
   expect(await standing()).toEqual(["broken"]);
});

it("counts what a capture read, unless the connection was edited meanwhile", async () => {
   const read = {
      input: { connectionName: "wh", kind: "table" as const, asked: "t" },
      reading: {
         columns: [{ name: "id", type: "number", nativeType: "INTEGER" }],
      },
      startedAt: new Date(),
   };
   const places = made.held.places(VERSION.environmentId);
   const elsewhere = { ...read, input: { ...read.input, connectionName: "x" } };
   made.held.hold(VERSION, CONTRACT);
   const seen = () => made.checks.standing(VERSION)!.map((s) => s.state);
   expect(seen()).toEqual(["waiting"]);

   environment.updateConnections(
      buildEnvironmentMalloyConfig([to("BIGINT")], root),
   );
   await made.held.recordReadings(VERSION.environmentId, [read], places);
   expect(seen()).toEqual(["waiting"]);
   await made.held.recordReadings(
      VERSION.environmentId,
      [read, elsewhere],
      made.held.places(VERSION.environmentId),
   );
   expect(seen()).toEqual(["bound"]);
});

it("counts each edit of a connection and of a storage destination, and says where the settings move a table", async () => {
   const catalog = {
      postgresConnection: {
         host: "catalog.internal",
         databaseName: "lake",
         userName: "publisher",
      },
   };
   const lake = (readableSchemas: string[]) => ({
      name: "lake",
      type: "ducklake" as const,
      managed: true,
      ducklakeConnection: { catalog, readableSchemas },
   });
   const destination = (name: string) => ({
      name,
      type: "ducklake" as const,
      ducklakeConnection: {
         catalog,
         storage: { bucketUrl: "gs://managed-tier/lake" },
         destinationSchema: "publisher_extracts",
      },
   });
   const { edits, settings } = environment.checkedConnections();
   const seen = [edits()];
   const placed = () => {
      seen.push(edits());
      const move = settings("lake")?.movesTo?.();
      return move && [move.destination, [...move.schemas].sort()];
   };
   const connect = (...schemas: string[]) =>
      environment.updateConnections(
         buildEnvironmentMalloyConfig([lake(schemas) as never], root),
      );
   connect("hr");
   expect(placed()).toBeUndefined();
   environment.setStorageDestinations([destination("one") as never]);
   expect(placed()).toEqual(["one", ["hr", "main"]]);
   environment.setStorageDestinations([destination("two") as never]);
   expect(placed()).toEqual(["two", ["hr", "main"]]);
   connect();
   expect(placed()).toEqual(["two", ["main"]]);
   // The destination's own schema may not be read, so no extract is built there.
   connect("publisher_extracts");
   expect(placed()).toBeUndefined();
   expect(new Set(seen).size).toBe(seen.length);
});
