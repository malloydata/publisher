// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Each cause that a publish can be refused for: what the publish answers, with
 * `strict` and with `strict=false`, which version is `latest` then, and what a query
 * answers while the cause lasts and once it is gone.
 */

import {
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   mock,
   spyOn,
} from "bun:test";
import * as fs from "fs";
import * as path from "path";
import type { components } from "../../api";
import { VersionController } from "../../controller/version.controller";
import { internalErrorToHttpError } from "../../errors";
import { heldServer, type HeldServer } from "../../test_helpers/held_server";
import { answerTo } from "../../test_helpers/every_query";
import { installSettings } from "../../test_helpers/settings_env";
import { writePackageFiles } from "../../test_helpers/temp_package";
import * as causes from "../compile/saves/publish_causes";
import * as inputReads from "../inputs/read_inputs";
import { withModel } from "../package/load_package";

type ApiConnection = components["schemas"]["Connection"];
type Told = "refused" | "answers";

interface Row {
   /** The file that has the cause. Its source is `s`, with a column `id`. */
   text: string;
   /** Makes the cause, where the text alone does not. What it answers takes it away. */
   breaks?(): (() => void) | Promise<() => void>;
   /** Takes the cause away. Absent, with no `breaks`: only another text can. */
   mends?(): Promise<unknown>;
   /** What a publish that is refused for it answers. */
   refusal: { status: number; says: RegExp };
   strictFalse: "refused" | "accepted";
   /** What a query of the accepted version's file answers while the cause lasts. */
   meanwhile?: Told;
   /** What that version reports of its inputs meanwhile. */
   reports?: Record<string, RegExp>;
}

const sql = (statement: string) => stand.server.warehouse.runSQL(statement);

const ROWS: Record<string, { cause: causes.PublishCause } & Row> = {
   "SQL that Publisher does not allow": {
      cause: "forbidden",
      text: `source: s is duckdb.sql("SELECT 1 AS id FROM duckdb_settings()")`,
      refusal: { status: 424, says: /duckdb_settings/ },
      strictFalse: "refused",
   },
   "a connection that the environment does not have": {
      cause: "unconfigured_connection",
      text: `source: s is elsewhere.table('t')`,
      mends: () => configure(duckdb("elsewhere")),
      refusal: {
         status: 424,
         says: /No connection named "elsewhere" found in config; the connections configured here are "warehouse"/,
      },
      strictFalse: "refused",
   },
   "a table that is not there": {
      cause: "table_unreadable",
      text: `source: s is warehouse.table('later')`,
      mends: () => sql("CREATE TABLE later AS SELECT 1 AS id"),
      refusal: { status: 424, says: /load-table-missing/ },
      strictFalse: "accepted",
      meanwhile: "refused",
   },
   "SQL that the database does not take": {
      cause: "sql_refused",
      text: `source: s is warehouse.sql("SELECT id FROM later")`,
      mends: () => sql("CREATE TABLE later AS SELECT 1 AS id"),
      refusal: { status: 424, says: /load-sql/ },
      strictFalse: "accepted",
      meanwhile: "refused",
   },
   "a database that does not answer for a schema": {
      cause: "not_finished",
      text: `source: s is warehouse.table('customers')`,
      breaks: () => {
         const { warehouse } = stand.server;
         const { fetchSchemaForTables } = warehouse;
         const away = spyOn(
            warehouse,
            "fetchSchemaForTables",
         ).mockImplementation(async function (
            this: typeof warehouse,
            tables,
            options,
         ) {
            const read = await fetchSchemaForTables.call(this, tables, options);
            for (const [key, table] of Object.entries(tables)) {
               if (!table.includes("customers")) continue;
               delete read.schemas[key];
               read.errors[key] =
                  "Connection terminated due to connection timeout";
            }
            return read;
         });
         return () => away.mockRestore();
      },
      refusal: { status: 503, says: /warehouse/ },
      strictFalse: "accepted",
      meanwhile: "refused",
   },
   "a database that does not answer for a column's type": {
      cause: "not_finished",
      text: `source: s is warehouse.table('customers')`,
      breaks: () =>
         readsTypes((reader) => ({
            ...reader,
            tables: async (tables) =>
               Object.fromEntries(
                  Object.entries(await reader.tables(tables)).map(
                     ([key, reading]) => [
                        key,
                        key.includes("customers")
                           ? {
                                unread: "catalog_query_failed" as const,
                                detail: "Its catalog gave no answer.",
                             }
                           : reading,
                     ],
                  ),
               ),
         })),
      refusal: { status: 424, says: /load-check-incomplete/ },
      strictFalse: "accepted",
      meanwhile: "answers",
      reports: { "load-contract-absent": /could not be read/ },
   },
   "a connection that does not open": {
      cause: "connection_not_opened",
      text: `source: s is away.table('t')`,
      breaks: () => awayDoesNotOpen(),
      mends: () => configure(duckdb("away")),
      refusal: { status: 424, says: /away/ },
      strictFalse: "accepted",
      meanwhile: "refused",
      reports: {
         "load-contract-absent": /connection that could not be opened/,
      },
   },
   "an output column that has no name": {
      cause: "unnamed_column",
      text: `source: s is warehouse.sql("SELECT id, 1 + 1 FROM customers")`,
      breaks: () =>
         readsTypes((reader) => ({
            ...reader,
            output: async (connection, text) => ({
               ...(await reader.output(connection, text)),
               unnamed: [2],
            }),
         })),
      refusal: { status: 424, says: /no name/ },
      strictFalse: "accepted",
      meanwhile: "answers",
      reports: {
         "load-contract-absent": /could not be read/,
         "load-sql-column-unnamed":
            /^Output column 2 of the SQL text that source s in other.malloy reads on connection warehouse has no name of its own\.$/,
      },
   },
   "a credential in a text": {
      cause: "credential",
      text: `source: s is warehouse.sql("SELECT id FROM customers WHERE name <> 'host=db password=made-up'")`,
      refusal: { status: 424, says: /credential/ },
      strictFalse: "accepted",
      meanwhile: "answers",
   },
   "a virtual source": {
      cause: "virtual_source",
      text: `##! experimental.virtual_source
type: row_type is { id :: number }
source: v is warehouse.virtual('nowhere')::row_type
source: s is warehouse.table('customers')`,
      refusal: { status: 424, says: /load-virtual-source/ },
      strictFalse: "accepted",
      meanwhile: "answers",
   },
   "a text that does not compile": {
      cause: "text_not_compiled",
      text: `source: s is warehouse.table('customers') extend { dimension: d is no_such_field }`,
      refusal: { status: 424, says: /no_such_field/ },
      strictFalse: "accepted",
      meanwhile: "refused",
   },
};

/** These are judged of a strict publish alone, so no other asks for their word. */
const STRICT_ALONE: readonly causes.PublishCause[] = [
   "credential",
   "virtual_source",
];

const GOOD = "source: s is warehouse.table('orders')";
/** With a table `t`. */
const duckdb = (name: string): ApiConnection => ({
   name,
   type: "duckdb",
   duckdbConnection: { setupSQL: "CREATE TABLE t AS SELECT 1 AS id" },
});

let stand: HeldServer;
beforeEach(async () => {
   stand = await heldServer();
});
afterEach(async () => {
   mock.restore();
   await stand.close();
});

const versions = () => stand.server.environment.getVersionService()!;

/** Has `connection` in the environment, as a request that edits it does. */
async function configure(connection: ApiConnection) {
   const { environment } = stand.server;
   const others = environment
      .listApiConnections()
      .filter(({ name }) => name !== connection.name);
   await environment.update({
      name: environment.getEnvironmentName(),
      connections: [...others, connection],
   });
}

/** Nothing listens where `away` leads, and only an open connection tells its dialect. */
async function awayDoesNotOpen(): Promise<() => void> {
   const { restore } = installSettings({
      env: {
         PUBLISHER_ALLOW_PROXY_CONNECTIONS: "true",
         PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
      },
   });
   await configure({
      name: "away",
      type: "publisher",
      publisherConnection: {
         connectionUri:
            "http://127.0.0.1:1/api/v0/environments/e/connections/c",
      },
   });
   return restore;
}

type Reader = ReturnType<typeof inputReads.nativeTypes>;
/** Until it is called back, column types are read through what `by` makes. */
function readsTypes(by: (reader: Reader) => Reader): () => void {
   const { nativeTypes } = inputReads;
   const read = spyOn(inputReads, "nativeTypes").mockImplementation((...args) =>
      by(nativeTypes(...args)),
   );
   return () => void read.mockRestore();
}

/** Publishes `text` beside a file that nothing is wrong with. Answers why it is refused. */
async function publish(versionId: string, text: string, accepted: boolean) {
   const source = path.join(stand.directory, `source-${versionId}`);
   writePackageFiles(
      source,
      { "good.malloy": GOOD, "other.malloy": text },
      { manifest: { name: "pkg", version: versionId } },
   );
   return versions()
      .publish("pkg", (to) => fs.promises.cp(source, to, { recursive: true }), {
         sourceLocation: source,
         promotion: "on-publish",
         accepted,
      })
      .then(
         () => undefined,
         (error: Error) => internalErrorToHttpError(error),
      );
}

const latest = async () => (await versions().listVersions("pkg")).latest;
const listed = async () =>
   (await versions().listVersions("pkg")).versions
      .map(({ versionId }) => versionId)
      .sort();

async function ask(versionId: string, file: string): Promise<Told> {
   const { loaded } = (await versions().getLoaded("pkg", versionId))!;
   const answer = await withModel(loaded, file, (model) =>
      answerTo(model!, "run: s -> { select: id; limit: 1 }", {}),
   );
   return "refused" in (answer as object) ? "refused" : "answers";
}

/** The message of each finding of the inputs of 2.0.0, by its code. */
async function reported(): Promise<Record<string, string>> {
   const { loaded } = (await versions().getLoaded("pkg", "2.0.0"))!;
   return Object.fromEntries(
      loaded.getInputFindings().map(({ code, message }) => [code, message]),
   );
}

const expectReports = async (reports: NonNullable<Row["reports"]>) =>
   expect(await reported()).toEqual(
      Object.fromEntries(
         Object.entries(reports).map(([code, says]) => [
            code,
            expect.stringMatching(says),
         ]),
      ),
   );

/** A new publish of 2.0.0 is refused for the cause, and all is as it was. */
async function expectRefused({ text, refusal }: Row, accepted: boolean) {
   const answer = await publish("2.0.0", text, accepted);
   expect(answer?.status).toBe(refusal.status);
   expect(JSON.stringify(answer?.json)).toMatch(
      new RegExp(refusal.says.source.replaceAll('"', String.raw`\\"`)),
   );
   expect(await listed()).toEqual(["1.0.0"]);
   expect(await latest()).toBe("1.0.0");
   expect(await ask("1.0.0", "good.malloy")).toBe("answers");
}

async function expectPublished() {
   expect(await latest()).toBe("2.0.0");
   expect(await ask("2.0.0", "good.malloy")).toBe("answers");
}

it("has a row for each cause", () => {
   expect(
      Object.fromEntries(
         Object.values(ROWS).map(({ cause, strictFalse }) => [
            cause,
            strictFalse,
         ]),
      ),
   ).toEqual(causes.PUBLISH_CAUSES);
});

for (const [what, row] of Object.entries(ROWS)) {
   describe(what, () => {
      const goesAway = Boolean(row.breaks ?? row.mends);
      const refuses = async (accepted: boolean) => {
         expect(await publish("1.0.0", GOOD, false)).toBeUndefined();
         const undo = await row.breaks?.();
         await expectRefused(row, accepted);
         undo?.();
         await row.mends?.();
         stand.server.forgetSchemas();
         if (!goesAway) return expectRefused(row, accepted);
         expect(await publish("2.0.0", row.text, accepted)).toBeUndefined();
         await expectPublished();
         expect(await ask("2.0.0", "other.malloy")).toBe("answers");
      };

      it("refuses a publish, until it is gone", () => refuses(false), 60_000);

      if (row.strictFalse === "refused") {
         it("refuses one with strict=false alike", () => refuses(true), 60_000);
         return;
      }

      it("does not refuse one with strict=false, whose other files answer", async () => {
         expect(await publish("1.0.0", GOOD, false)).toBeUndefined();
         const told = spyOn(causes, "refusesEach");
         const undo = await row.breaks?.();
         try {
            expect(await publish("2.0.0", row.text, true)).toBeUndefined();
            expect(told.mock.calls.flatMap(([cause]) => cause ?? [])).toEqual(
               STRICT_ALONE.includes(row.cause)
                  ? []
                  : expect.arrayContaining([row.cause]),
            );
         } finally {
            told.mockRestore();
         }
         await expectPublished();
         expect(await ask("2.0.0", "other.malloy")).toBe(row.meanwhile!);
         if (row.reports) await expectReports(row.reports);
         undo?.();
         await row.mends?.();
         stand.server.forgetSchemas();
         await stand.held.tryNow({
            environmentName: "e1",
            packageName: "pkg",
            versionId: "2.0.0",
         });
         await stand.held.captureWaiting();
         await expectPublished();
         expect(await ask("2.0.0", "other.malloy")).toBe(
            goesAway ? "answers" : row.meanwhile!,
         );
         if (row.reports) expect(await reported()).toEqual({});
      }, 60_000);

      if (!row.reports) return;
      it("answers and reports the same after a restart", async () => {
         expect(await publish("1.0.0", GOOD, false)).toBeUndefined();
         const undo = await row.breaks?.();
         expect(await publish("2.0.0", row.text, true)).toBeUndefined();
         await stand.restart();
         expect(await ask("2.0.0", "other.malloy")).toBe(row.meanwhile!);
         await expectReports(row.reports!);
         undo?.();
      }, 60_000);
   });
}

describe("a connection that opens after the publish, whose table is not there", () => {
   const VERSION = {
      environmentName: "e1",
      packageName: "pkg",
      versionId: "2.0.0",
   };
   const NOT_OPENED = {
      connectionName: "away",
      handle: "connection:",
      reason: "not_finished",
   };
   let undo: () => void;
   beforeEach(async () => {
      undo = await awayDoesNotOpen();
      const text = "source: s is away.table('gone')";
      expect(await publish("2.0.0", text, true)).toBeUndefined();
   });
   afterEach(() => undo());

   const refusalOf = (run: Promise<unknown>) =>
      run.then(
         () => undefined,
         (error: Error) => internalErrorToHttpError(error),
      );
   /** The list of a publish's answer, and that of the contract route. */
   async function lists(): Promise<unknown[]> {
      const { loaded } = (await versions().getLoaded("pkg", "2.0.0"))!;
      const route = new VersionController({
         getEnvironment: async () => stand.server.environment,
      } as never).getContract("e1", "pkg", "2.0.0");
      const { json } = (await refusalOf(route))!;
      return [
         loaded.missingInputs().missingInputs,
         (json as { missingInputs?: unknown }).missingInputs,
      ];
   }

   it("is in neither list any more, and its table is, a restart included", async () => {
      expect(await lists()).toEqual([[NOT_OPENED], [NOT_OPENED]]);
      await configure(duckdb("away"));
      stand.server.forgetSchemas();
      await stand.held.tryNow(VERSION);
      await stand.held.captureWaiting();
      const gone = [
         {
            connectionName: "away",
            handle: "gone",
            reason: "table_unreadable",
         },
      ];
      expect(await lists()).toEqual([gone, gone]);
      expect(await ask("2.0.0", "good.malloy")).toBe("answers");
      await stand.restart({ captures: false });
      expect(await lists()).toEqual([gone, gone]);
   }, 60_000);

   it("is named by a strict reload while it does not open", async () => {
      const row = await versions().getVersion("pkg", "2.0.0");
      const refused = await refusalOf(
         stand.server.environment.reloadVersionInputs("pkg", row, {
            strict: true,
         }),
      );
      expect(refused).toMatchObject({
         status: 424,
         json: {
            message:
               "Version 2.0.0 of package pkg has no whole contract yet: connection away could not be opened.",
            inputFindings: [
               {
                  code: "load-check-incomplete",
                  severity: "error",
                  message: "Connection away could not be opened.",
                  detail: { connection: "away" },
               },
            ],
         },
      });
   }, 60_000);
});
