// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A version published on DuckDB 1.x that this server holds: what its queries and
 * builds are told of its own files, which DuckDB may read otherwise now.
 */

import { unloadVersion } from "../../test_helpers/unload_version";
import {
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   setSystemTime,
   spyOn,
} from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { internalErrorToHttpError } from "../../errors";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import {
   type MetricsHarness,
   startMetricsHarness,
} from "../../test_helpers/metrics_harness";
import { resetInstrumentsForTesting } from "../../telemetry";
import {
   type QueryCommand,
   QueryUseCase,
   REST_QUERY_OPTIONS,
} from "../../usecases/query";
import { VersionRef } from "../core/identity";
import type { StartingEnvironment } from "../environment/environment";
import { ConnectionChecks } from "../inputs/connection_checks";
import { QuerySlots } from "../query/query_concurrency";
import type { PackageLookup } from "../server_root/environment_ports";

const NAME = {
   environmentName: "e1",
   packageName: "pkg",
   versionId: "1.0.0",
};
const ADVICE = "give the expression a name, as in `trim(name) AS name`";
const ROWS = "id,label\n1,2\n";
const BY_ID = "run: t -> { group_by: id }";
const FROM_FILE = "source: t is duckdb.table('t.csv')\n";

let stand: HeldServer;
let told: Partial<StartingEnvironment>;
let slots: QuerySlots;
const spies: { mockRestore(): void }[] = [];
beforeEach(async () => {
   told = {};
   slots = new QuerySlots();
   stand = await heldServer(undefined, () => told);
});
afterEach(async () => {
   setSystemTime();
   for (const spy of spies.splice(0)) spy.mockRestore();
   await stand.close();
});

const environment = () => stand.server.environment;

/** Writes the version's file as `text`. */
async function table(text: string): Promise<void> {
   const versions = environment().getVersionService()!;
   const row = await versions.getVersion(NAME.packageName, NAME.versionId);
   fs.writeFileSync(path.join(await versions.folderPath(row), "t.csv"), text);
}

/** Held as 0.29.6 published it. `rename` writes a column's name as it was. */
async function publishedOnDuckdb1(
   model: string,
   csv = ROWS,
   rename: (name: string) => string = (name) => name,
): Promise<void> {
   const { server, held, directory } = stand;
   await server.publish({ "m.malloy": model, "t.csv": csv });
   const now = JSON.stringify(await server.contract());
   const contract = {
      ...JSON.parse(now, (key, value) =>
         key === "name" ? rename(value) : value,
      ),
      capturedBy: { publisher: "0.29.6" },
   };
   told = {
      contracts: undefined,
      contractOf: async () => ({ state: "held", contract, skipped: [] }),
   };
   held.release(NAME);
   unloadVersion(environment(), NAME.packageName, NAME.versionId);
   for (const each of fs.readdirSync(directory)) {
      fs.rmSync(path.join(directory, each), { recursive: true });
   }
}

/** Asks as REST and MCP do: the rows, or the refusal's body. */
const ask = (query = BY_ID, over: Partial<QueryCommand> = {}) =>
   new QueryUseCase(
      { getEnvironment: async () => environment() } as unknown as PackageLookup,
      slots,
   )
      .run(
         {
            environmentName: NAME.environmentName,
            packageName: NAME.packageName,
            modelPath: "m.malloy",
            query,
            version: VersionRef.parse(NAME.versionId),
            identity: {},
            ...over,
         },
         { ...REST_QUERY_OPTIONS, shape: "compact", querySlotLabel: "q" },
         () => "rows" as const,
      )
      .catch((error: unknown) => {
         const { status, json } = internalErrorToHttpError(error as Error, {
            log: false,
         });
         return {
            status,
            reason: json.reason,
            code: json.finding?.code,
            text: JSON.stringify(json),
         };
      });

/** How `GET …/versions/{v}/inputs` says the version's one input stands. */
async function stands() {
   const { loaded } = (await environment()
      .getVersionService()!
      .getLoaded(NAME.packageName, NAME.versionId))!;
   const { inputs } = loaded.inputsAnswer();
   expect(inputs).toHaveLength(1);
   return inputs![0]!;
}

/** Holds each check of the version's files until it is let go. */
function heldChecks(): () => void {
   const { promise, resolve } = Promise.withResolvers<void>();
   const { check } = ConnectionChecks.prototype;
   spies.push(
      spyOn(ConnectionChecks.prototype, "check").mockImplementation(
         async function (this: ConnectionChecks, ...args) {
            await promise;
            return check.apply(this, args);
         },
      ),
   );
   return resolve;
}

/** Whether `waiting` is still waiting after `ms`. */
const waits = (waiting: Promise<unknown>, ms = 500) =>
   Promise.race([
      waiting.then(() => false),
      new Promise<true>((resolve) => setTimeout(() => resolve(true), ms)),
   ]);

it("answers no other column's rows for one that DuckDB names otherwise now, and says what to write", async () => {
   await publishedOnDuckdb1(
      `source: t is duckdb.sql("""SELECT id, trim(n) FROM (VALUES (1, ' a ')) v(id, n)""")\n`,
      undefined,
      (name) => (name === '"trim"(n)' ? `main.${name}` : name),
   );
   for (const query of [
      'run: t -> { group_by: `main."trim"(n)` }',
      "run: t -> { select: * }",
      BY_ID,
   ]) {
      const answer = await ask(query);
      expect(answer).toMatchObject({
         status: 409,
         code: "load-type-field-missing",
      });
      expect((answer as { text: string }).text).toContain(ADVICE);
   }
   const { loaded } = (await environment()
      .getVersionService()!
      .getLoaded(NAME.packageName, NAME.versionId))!;
   const [finding] = loaded.getInputFindings();
   expect(finding?.why).toContain(ADVICE);
}, 60_000);

it("lists a file as refused while its source is, and never as bound before", async () => {
   await publishedOnDuckdb1(FROM_FILE);
   await table("id,label\nx,2\n");
   expect(await stands()).not.toHaveProperty("verdict", "bound");
   expect(await ask()).toMatchObject({ status: 409, reason: "SOURCE_REFUSED" });
   expect(await stands()).toMatchObject({
      state: "broken",
      verdict: "refused",
      columns: [{ name: "id" }],
      findings: [{ code: "load-type-field-mismatch" }],
   });
}, 60_000);

it("lists a file as bound once its check found it as it was", async () => {
   await publishedOnDuckdb1(FROM_FILE);
   expect(await stands()).toMatchObject({ state: "waiting" });
   expect(await ask()).toBe("rows");
   expect(await stands()).toMatchObject({ state: "bound", verdict: "bound" });
}, 60_000);

describe("SQL that DuckDB fails", () => {
   it("is refused, and is to be changed, where DuckDB takes it no longer", async () => {
      // `seen` is text to the release that published it, a TIMESTAMPTZ to this one.
      await publishedOnDuckdb1(
         `source: t is duckdb.sql("""SELECT id, CASE WHEN id = 1 THEN seen ELSE 'gold'::ENUM('gold', 'silver') END AS d, 'plainword' AS w FROM 't.csv'""")\n`,
         "id,seen\n1,a\n",
      );
      await table("id,seen\n1,2024-01-02 03:04+00\n");
      const answer = await ask();
      expect(answer).toMatchObject({
         status: 409,
         reason: "SOURCE_REFUSED",
         code: "load-sql-refused",
      });
      const { text } = answer as { text: string };
      expect(text).toContain("publish the package again");
      // DuckDB's error names the ENUM's values and quotes the SQL: for the log.
      expect(text).not.toMatch(/gold|plainword|ENUM/);
   }, 60_000);

   it("answers again once the data is back that alone made it fail", async () => {
      await publishedOnDuckdb1(
         `source: t is duckdb.sql("SELECT id, sum(label) AS total FROM 't.csv' GROUP BY id")\n`,
      );
      // No row yet: DuckDB reads each column as text, and sums none.
      await table("id,label\n");
      expect(await ask()).toMatchObject({ code: "load-sql-refused" });
      await table(ROWS);
      // It is read again after a minute, by the next query.
      setSystemTime(new Date(Date.now() + 120_000));
      expect(await ask()).toBe("rows");
   }, 60_000);
});

it("fails a build whose file is not checked yet as one to try again, then goes by what the check found", async () => {
   await publishedOnDuckdb1(
      `${FROM_FILE}#(materialize) name="kept_t"\nsource: kept is t -> { group_by: id }\n`,
   );
   const letGo = heldChecks();
   const { failures } = await stand.server.build();
   expect(failures).toHaveLength(1);
   expect(JSON.parse(failures[0]!)).toMatchObject({
      code: "source_refused",
      retryable: true,
   });
   letGo();
   expect((await stand.server.build()).failures).toEqual([]);
   expect(await ask("run: kept -> { group_by: id }")).toBe("rows");
}, 90_000);

describe("a query that waits for the check of a file", () => {
   let metrics: MetricsHarness;
   beforeEach(async () => {
      metrics = await startMetricsHarness();
      resetInstrumentsForTesting();
   });
   afterEach(async () => {
      await metrics.shutdown();
      resetInstrumentsForTesting();
   });

   it("stops waiting when its client goes away or its time is up, and gives its slot back", async () => {
      await publishedOnDuckdb1(FROM_FILE);
      const letGo = heldChecks();
      const client = new AbortController();
      const left = ask(BY_ID, { clientSignal: client.signal });
      expect(await waits(left)).toBe(true);
      expect(slots.active).toBe(1);
      client.abort();
      expect(await waits(left)).toBe(false);
      expect(await waits(ask(BY_ID, { timeoutMs: 300 }), 3_000)).toBe(false);
      expect(slots.active).toBe(0);
      letGo();
      expect(await ask()).toBe("rows");
      const waited = (outcome: string) =>
         metrics.collectHistogram("publisher_input_check_wait_seconds", {
            outcome,
         });
      expect(await waited("left")).toMatchObject({ count: 2 });
      expect(await waited("permitted")).toMatchObject({ count: 1 });
   }, 60_000);
});
