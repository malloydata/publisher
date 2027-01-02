// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A version that is in the store with no whole contract is captured after the start:
 * it answers with all that can be read, and a later try reads the rest. The tables
 * that were built for it before stay at their addresses.
 */

import { MalloyConfig } from "@malloydata/malloy";
import { afterEach, beforeEach, expect, it, mock, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   contractServer,
   type ContractServer,
} from "../../test_helpers/contract_server";
import { putContractLocation } from "../../test_helpers/contract_location";
import { checksOver, modelsIn } from "../../test_helpers/held_checks";
import { sha256Hex } from "../address/digest";
import { ConnectionPoolExhaustedError } from "../../errors";
import { VERSION_OUTPUT } from "../address/compiler_output";
import type { StartingEnvironment } from "../environment/environment";
import { VersionFiles } from "../compile/saves/version_file";
import { VersionMaker } from "../compile/saves/version_maker";
import type { VersionRecord } from "../compile/saves/version_record";
import type { VersionContract } from "../inputs/contract";
import {
   completedFileHash,
   REQUESTS_OF_NEW_PUBLISH,
} from "../inputs/capture_requests";
import { encodeCheckState } from "../inputs/check_state";
import * as inputReads from "../inputs/read_inputs";
import { PackageLoadPool } from "../package/load/package_load_pool";
import { backgroundWorkInFlight } from "../core/background_work";
import { bindAtStart } from "./bind_at_start";
import { HeldVersions } from "./held_versions";
import { startVersions } from "./start_versions";

const FILES = {
   "orders.malloy": `source: orders is warehouse.table('orders') extend {
   #(rollup) grain=["region"]
   measure: n is count()
}
#(materialize)
source: kept is orders -> { group_by: region; aggregate: n }`,
   "customers.malloy": `source: customers is warehouse.table('customers')
#(materialize)
source: by_region is customers -> { group_by: region; aggregate: n is count() }`,
};
const NAME = { environmentName: "e1", packageName: "pkg", versionId: "1.0.0" };
const KEY = ["env-1", "pkg", "1.0.0"] as const;

let directory: string;
let server: ContractServer;
let pool: PackageLoadPool;
let openChecks: ReturnType<typeof checksOver>;
beforeEach(async () => {
   directory = fs.mkdtempSync(path.join(os.tmpdir(), "capture-kept-"));
   pool = new PackageLoadPool(1);
   server = await contractServer();
   openChecks = checksOver(server.environment);
});
afterEach(async () => {
   await server.close();
   await pool.shutdown();
   fs.rmSync(directory, { recursive: true, force: true });
});

/** What a spec puts in place of a part of the server, from the next try on. */
interface Instead {
   environment?: Partial<StartingEnvironment>;
   bind?: typeof bindAtStart;
   /** Is awaited once, while the job of a capture compiles. */
   duringJob?: () => Promise<unknown>;
}

/** What one start of a server holds, before any capture. */
const started = async (instead: Instead = {}) => {
   const { checks, held: heldChecks } = await openChecks();
   const made: string[] = [];
   const maker = new VersionMaker(pool);
   const given = {
      directory,
      maker: {
         make: (version: Parameters<VersionMaker["make"]>[0]) => (
            made.push(version.packageName),
            maker.make(version)
         ),
         write: maker.write.bind(maker),
         buildModels: maker.buildModels.bind(maker),
      },
      bind: ((...args) =>
         (instead.bind ?? bindAtStart)(...args)) as typeof bindAtStart,
   };
   const held = new HeldVersions({
      models: modelsIn(directory),
      ...given,
      checks: () => heldChecks,
      inStore: async () => ({
         versions: await server.environment.atStart().versions(),
         saves: new Set(),
      }),
      pool: {
         makeSaves: async (request) => {
            const { duringJob } = instead;
            instead.duringJob = undefined;
            await duringJob?.();
            return pool.makeSaves(request);
         },
      },
      environment: () => ({
         ...server.environment.atStart(),
         ...instead.environment,
      }),
   });
   const { started } = await startVersions({
      ...given,
      hold: heldChecks.hold,
      environments: [server.environment.atStart()],
      inStore: undefined,
      workers: 1,
      progress: () => {},
   });
   for (const version of started) held.hold(version);
   return { held, made, checks };
};
const shown = (held: HeldVersions) => {
   const version = held.get(NAME)!;
   if (version.state !== "loaded") return { state: version.state };
   const { compiled, binding } = version.record.current;
   return {
      state: version.state,
      files: Object.fromEntries<string>(
         compiled!.version.files.map((file) => [file.path, file.state]),
      ),
      bound: Object.keys(binding.tables).sort(),
      missing: version.missing.map(({ asked, lacks }) => `${asked} ${lacks}`),
   };
};
const keyOf = (held: HeldVersions) => {
   const version = held.get(NAME)!;
   if (version.state !== "loaded") throw new Error(version.state);
   return version.record.current.compiled!.key;
};
const versionFiles = async () =>
   [...(await new VersionFiles(directory).store.list()).keys()].sort();
const whole = () => server.store.getWholeVersionContract!(...KEY);
/** Keep `contract` as an earlier release did. */
/** Has the version keep `contract` as a 0.30.x server does, in place of its own. */
const keepContract = async (contract: unknown) => {
   const [row] = await server.environment.atStart().versions();
   await server.store.deleteVersionContract(...KEY);
   await server.store.putCapturedVersionContract(...KEY, {
      contentHash: row!.contentHash,
      contract: JSON.stringify(contract),
   });
};
const addressesOf = async () => {
   const { status, built } = await server.build();
   expect(status).toBe("MANIFEST_FILE_READY");
   return built.map((table) => table.split(" ").at(-1)!).sort();
};
const nameOfInput = ({ handle }: { handle: string }) =>
   handle.includes("customers") ? "customers" : "orders";
const SAVED = { "customers.malloy": "saved", "orders.malloy": "saved" };

it("captures one with no contract, whose tables stay where they are, and the next start reads nothing", async () => {
   await server.publish(FILES);
   const addresses = await addressesOf();
   expect(addresses).toHaveLength(3);
   await server.store.deleteVersionContract(...KEY);

   const { held } = await started();
   expect(shown(held)).toMatchObject({ state: "no_contract" });
   await held.captureWaiting();
   const captured = shown(held);
   expect(captured).toEqual({
      state: "loaded",
      files: SAVED,
      bound: addresses,
      missing: [],
   });
   expect((await whole())!.capturedAt).toBeInstanceOf(Date);
   expect(await versionFiles()).toEqual([keyOf(held)]);

   await server.warehouse.runSQL("DROP TABLE customers");
   const next = await started();
   expect(shown(next.held)).toEqual(captured);
   expect(next.made).toEqual([]);
}, 90_000);

it("captures before the server is ready what has no contract, and leaves what takes too long for later", async () => {
   await server.publish(FILES);
   await server.store.deleteVersionContract(...KEY);

   const { promise: held, resolve: goOn } = Promise.withResolvers<void>();
   const slow = await started({ duringJob: () => held });
   let ended = 0;
   const start = { workers: 2, ended: () => void ended++ };
   await slow.held.captureFound({ ...start, timeoutMs: 50 });
   expect({ ended, ...shown(slow.held) }).toEqual({
      ended: 1,
      state: "no_contract",
   });
   expect(slow.held.versionsOf(NAME.environmentName)).toMatchObject([
      { awaitsCapture: { serves: false, connections: [] } },
   ]);
   goOn();
   await slow.held.captureWaiting();
   expect(shown(slow.held)).toMatchObject({ state: "loaded", files: SAVED });

   await server.store.deleteVersionContract(...KEY);
   const next = await started();
   await next.held.captureFound({ ...start, timeoutMs: 60_000 });
   expect(ended).toBe(2);
   expect(shown(next.held)).toMatchObject({ state: "loaded", files: SAVED });
   expect(await whole()).not.toBeNull();
   // What an earlier start left is deleted also when nothing is left to capture.
   await new VersionFiles(directory).put("a".repeat(64), {
      contentHash: "of another content",
      compilerOutput: VERSION_OUTPUT,
      files: [],
      readAt: [],
      dialects: [],
   });
   await next.held.captureWaiting();
   expect(await versionFiles()).toEqual([keyOf(next.held)]);
}, 90_000);

it("answers with the rest while one table cannot be read, and binds what is stored over it once it can", async () => {
   await server.publish(FILES);
   const addresses = await addressesOf();
   await server.store.deleteVersionContract(...KEY);
   await server.warehouse.runSQL("ALTER TABLE customers RENAME TO hidden");

   const { held, checks } = await started();
   const judged = () =>
      checks.standing({ environmentId: "env-1", ...NAME })?.map(nameOfInput);
   expect(judged()).toBeUndefined();
   const others = [
      ["a", "of another content"],
      ["b", (await server.environment.atStart().versions())[0]!.contentHash],
   ].map(([letter, contentHash]) => ({
      key: letter!.repeat(64),
      contentHash: contentHash!,
   }));
   for (const { key, contentHash } of others) {
      await new VersionFiles(directory).put(key, {
         contentHash,
         compilerOutput: VERSION_OUTPUT,
         files: [],
         readAt: [],
         dialects: [],
      });
   }
   await held.captureWaiting();
   // One of its own content may be an earlier try's.
   expect(await versionFiles()).toEqual([others[1]!.key, keyOf(held)].sort());
   const partly = shown(held) as { bound: string[] };
   expect(partly).toMatchObject({
      state: "loaded",
      files: { "customers.malloy": "refused", "orders.malloy": "saved" },
      missing: ["customers schema"],
   });
   expect(partly.bound).toHaveLength(2);
   // Without this, none of its queries could be judged.
   expect(judged()).toEqual(["orders"]);
   expect(await whole()).toBeNull();

   // A try that finds nothing more leaves what answers as it is.
   const { record } = held.get(NAME) as { record?: unknown };
   await held.tryNow(NAME);
   expect((held.get(NAME) as { record?: unknown }).record).toBe(record);

   await server.warehouse.runSQL("ALTER TABLE hidden RENAME TO customers");
   await held.tryNow(NAME);
   expect(shown(held)).toEqual({
      state: "loaded",
      files: SAVED,
      bound: addresses,
      missing: [],
   });
   expect(await whole()).not.toBeNull();
}, 90_000);

it("reads nothing at the next start for a version whose own text keeps it from a whole contract", async () => {
   const { typesBefore031 } = inputReads;
   const output = mock(() => {});
   const types = spyOn(inputReads, "typesBefore031").mockImplementation(
      (...args) => {
         const reader = typesBefore031(...args);
         return {
            ...reader,
            output: async (connection, text) => {
               output();
               const read = await reader.output(connection, text);
               // The second column has a name that the database does not know.
               return "columns" in read
                  ? { ...read, columns: read.columns.slice(0, 1) }
                  : read;
            },
         };
      },
   );
   const { warehouse } = server;
   const reads = [
      output,
      spyOn(warehouse, "fetchSchemaForTables"),
      spyOn(warehouse, "fetchSchemaForSQLStruct"),
   ];
   const readNow = () =>
      reads.reduce((n, read) => n + read.mock.calls.length, 0);
   try {
      await server.publish({
         "s.malloy": `source: s is warehouse.sql("SELECT id, 1 + 1 FROM orders")`,
      });
      await server.store.deleteVersionContract(...KEY);
      for (const read of reads) read.mockClear();
      const start = { workers: 1, timeoutMs: 60_000, ended: () => {} };
      const first = await started();
      await first.held.captureFound(start);
      expect(shown(first.held)).toMatchObject({
         files: { "s.malloy": "saved" },
      });
      expect(await whole()).toBeNull();
      expect(readNow()).toBeGreaterThan(0);

      for (const read of reads) read.mockClear();
      const next = await started();
      await next.held.captureFound(start);
      await next.held.captureWaiting();
      expect(readNow()).toBe(0);
      expect(next.made).toEqual([]);
      expect(shown(next.held)).toEqual(shown(first.held));
   } finally {
      types.mockRestore();
      for (const read of reads.slice(1)) read.mockRestore();
   }
}, 90_000);

it("refuses what an earlier release refused until a check has read it, over a capture and a restart too", async () => {
   await server.publish(FILES);
   const contract = await server.contract();
   const customers = contract.inputs.find(({ handle }) =>
      handle.includes("customers"),
   )!;
   const refused = {
      connectionName: customers.connectionName,
      handle: customers.handle,
      verdict: "refused",
      reason: "refused",
      findings: [{ code: "load-column-type-changed", cause: "origin" }],
      at: "2026-01-01T00:00:00.000Z",
   };
   // The capture reads the types, and no input of the contract again.
   const { upstreamSchemas: _, ...untyped } = contract;
   await server.store.deleteVersionContract(...KEY);
   await keepContract(untyped);
   const [row] = await server.environment.atStart().versions();
   await server.store.putVersionInputChecks(...KEY, {
      contentHash: row!.contentHash,
      checkState: encodeCheckState({
         checkedAt: refused.at,
         // Made for some contract: which one is not asked.
         contract: "a contract's hash",
         findings: [],
         extracts: {},
         verdicts: [refused],
      } as never),
   });
   const broken = ({ checks }: Awaited<ReturnType<typeof started>>) =>
      checks
         .standing({ environmentId: "env-1", ...NAME })!
         .filter(({ state }) => state === "broken")
         .map(nameOfInput);

   await server.warehouse.runSQL("ALTER TABLE customers RENAME TO hidden");
   const first = await started();
   expect(broken(first)).toEqual(["customers"]);
   await first.held.captureWaiting();
   expect(broken(first)).toEqual(["customers"]);
   expect(broken(await started())).toEqual(["customers"]);

   await server.warehouse.runSQL("ALTER TABLE hidden RENAME TO customers");
   const last = await started();
   await last.held.captureWaiting();
   await last.checks.check(
      { environmentId: "env-1", ...NAME },
      async () => server.warehouse,
   );
   expect(broken(last)).toEqual([]);
}, 90_000);

it("leaves the contract as it is while a connection is another kind of database, and completes it once it is set back", async () => {
   await server.publish(FILES);
   const { inputs, ...contract } = await server.contract();
   await keepContract({
      ...contract,
      inputs: inputs.filter(({ handle }) => !handle.includes("customers")),
   });
   const stored = async () =>
      (await server.store.getVersionContract(...KEY))!.contract;
   const before = await stored();
   const { malloyConfig } = server.environment.atStart();
   const asSnowflake = () => {
      const own = malloyConfig();
      const config = new MalloyConfig({ connections: {} });
      config.wrapConnections(() => ({
         lookupConnection: async (name) =>
            new Proxy(await own.connections.lookupConnection(name), {
               get: (on, key) =>
                  key === "dialectName"
                     ? "snowflake"
                     : Reflect.get(on, key, on),
            }),
      }));
      return config;
   };
   const instead: Instead = { environment: { malloyConfig: asSnowflake } };
   const read = spyOn(server.warehouse, "fetchSchemaForTables");
   const first = await started(instead);
   await first.held.captureWaiting();
   const partly = shown(first.held);
   expect(partly).toMatchObject({ missing: ["customers schema"] });
   expect(await stored()).toBe(before);
   const second = await started(instead);
   expect(shown(second.held)).toEqual(partly);
   await second.held.captureWaiting();
   expect(shown(second.held)).toEqual(partly);
   expect(await stored()).toBe(before);
   expect(await whole()).toBeNull();
   expect(read).not.toHaveBeenCalled();
   read.mockRestore();

   instead.environment = undefined;
   await second.held.tryNow(NAME);
   expect(shown(second.held)).toMatchObject({ files: SAVED, missing: [] });
   expect(JSON.parse((await whole())!.file).schema.connections).toEqual([
      { name: "warehouse", dialect: "duckdb" },
   ]);
}, 90_000);

it("goes on with what answers when a later try cannot reach what it needs", async () => {
   await server.publish(FILES);
   await server.store.deleteVersionContract(...KEY);
   await server.warehouse.runSQL("ALTER TABLE customers RENAME TO hidden");
   const instead: Instead = {};
   const { held } = await started(instead);
   await held.captureWaiting();
   const partly = shown(held);
   expect(partly).toMatchObject({ state: "loaded" });
   const { record } = held.get(NAME) as { record?: unknown };
   const stays = async () => {
      await held.tryNow(NAME);
      expect((held.get(NAME) as { record?: unknown }).record).toBe(record);
      expect(shown(held)).toEqual(partly);
   };

   await server.warehouse.runSQL("ALTER TABLE hidden RENAME TO customers");
   const reason = "its host's location does not answer";
   instead.environment = {
      contractOf: async () => ({ state: "unread", reason }),
   };
   await stays();
   const { contracts } = server.environment.atStart();
   instead.environment = {
      contracts: {
         ...contracts!,
         getWholeVersionContract: () => Promise.reject(new Error("busy")),
      },
   };
   await stays();
   instead.environment = undefined;
   instead.bind = () => Promise.reject(new Error("busy"));
   await stays();

   instead.bind = undefined;
   await held.tryNow(NAME);
   expect(shown(held)).toMatchObject({ files: SAVED, missing: [] });
}, 90_000);

it("keeps the stored tables that answer when a later try finds the database with no room", async () => {
   await server.publish(FILES);
   await addressesOf();
   await server.store.deleteVersionContract(...KEY);
   await server.warehouse.runSQL("ALTER TABLE customers RENAME TO hidden");
   const { held } = await started();
   await held.captureWaiting();
   const { bound } = shown(held) as { bound: string[] };
   expect(bound).toHaveLength(2);
   await server.warehouse.runSQL("ALTER TABLE hidden RENAME TO customers");

   const { record } = held.get(NAME) as { record: VersionRecord };
   const tables = Object.values(record.current.binding.tables).map(
      (table) => (table as { tableName: string }).tableName,
   );
   const read = server.warehouse.runSQL;
   let turnedAway = 0;
   server.warehouse.runSQL = function (sql, options) {
      if (!tables.some((table) => sql.includes(table))) {
         return read.call(this, sql, options);
      }
      turnedAway++;
      return Promise.reject(new ConnectionPoolExhaustedError("No room."));
   };
   // What an earlier bind read stands for no longer.
   const { now } = Date;
   const later = spyOn(Date, "now").mockImplementation(
      () => now() + 60 * 60_000,
   );
   try {
      await held.tryNow(NAME);
   } finally {
      later.mockRestore();
      server.warehouse.runSQL = read;
   }
   expect(turnedAway).toBeGreaterThan(0);
   const after = shown(held) as { bound: string[] };
   expect(after).toMatchObject({ files: SAVED, missing: [] });
   expect(after.bound).toEqual(expect.arrayContaining(bound));
}, 90_000);

it("does not keep what it captured when its host names a contract meanwhile", async () => {
   await server.publish(FILES);
   const { upstreamSchemas: _, ...untyped } = await server.contract();
   const [row] = await server.environment.atStart().versions();
   const folder = await server.environment.atStart().folderOf(row!);
   const file = path.join(folder, "..", "contract.json");
   const hostWrites = (contract: object) =>
      fs.writeFileSync(file, JSON.stringify({ schema: contract }));
   hostWrites(untyped);
   const { contentHash } = row!;
   const contracts = [
      // Recorded while there was none, and one of an earlier release.
      () => server.store.deleteVersionContract(...KEY),
      () => keepContract(untyped),
   ];
   for (const contractBefore of contracts) {
      await putContractLocation(server.db, KEY, null, contentHash);
      await contractBefore();
      const { held } = await started({
         duringJob: () =>
            putContractLocation(server.db, KEY, file, contentHash),
      });
      await held.captureWaiting();
      expect(await whole()).toBeNull();
      expect(await server.store.getCaptureRequests!(...KEY)).toBeNull();
   }

   // The file of the host changes while the one before is completed.
   const [first] = untyped.inputs;
   const { held } = await started({
      duringJob: async () => hostWrites({ ...untyped, inputs: [first] }),
   });
   await held.captureWaiting();
   expect(await whole()).toBeNull();
   await held.tryNow(NAME);
   expect(
      completedFileHash(await server.store.getCaptureRequests!(...KEY)),
   ).toBe(sha256Hex(fs.readFileSync(file)));
}, 90_000);

it("does not call a package loaded whose index.malloy cannot be read yet", async () => {
   await server.publish({
      ...FILES,
      "index.malloy": `import "customers.malloy"\nexport { customers }`,
   });
   await server.store.deleteVersionContract(...KEY);
   await server.warehouse.runSQL("ALTER TABLE customers RENAME TO hidden");
   const { held } = await started();
   const errorNow = () => held.versionOf("e1", "pkg", "1.0.0")!.error?.message;
   // It waits for its capture, which is no failure.
   expect(errorNow()).toBeUndefined();
   await held.captureWaiting();
   expect(errorNow()).toContain("index.malloy");
   await server.warehouse.runSQL("ALTER TABLE hidden RENAME TO customers");
   await held.tryNow(NAME);
   expect(errorNow()).toBeUndefined();
}, 90_000);

it("completes a contract that lacks the types of its tables, at the addresses that were built", async () => {
   await server.publish(FILES);
   const addresses = await addressesOf();
   const { upstreamSchemas: _, ...untyped } = await server.contract();
   await keepContract(untyped);

   const { held } = await started();
   expect(shown(held)).toMatchObject({
      state: "loaded",
      files: SAVED,
      bound: [],
      missing: ["customers types", "orders types"],
   });
   await held.captureWaiting();
   expect(shown(held)).toEqual({
      state: "loaded",
      files: SAVED,
      bound: addresses,
      missing: [],
   });
   const file = JSON.parse((await whole())!.file) as {
      schema: VersionContract;
   };
   expect(file.schema.inputs).toEqual(untyped.inputs);
}, 90_000);

it("captures none that stores nothing and has every schema", async () => {
   await server.publish({
      "orders.malloy": "source: orders is warehouse.table('orders')",
   });
   const { upstreamSchemas: _, ...untyped } = await server.contract();
   await keepContract(untyped);
   await server.warehouse.runSQL("DROP TABLE orders");
   const { held } = await started();
   const version = held.get(NAME);
   expect(shown(held)).toMatchObject({ state: "loaded", missing: [] });
   await held.captureWaiting();
   expect(held.get(NAME)).toBe(version);
   expect(await whole()).not.toBeNull();
}, 90_000);

it("refuses only the file whose SQL its database does not take, and goes on by the rule of its publish", async () => {
   await server.publish({
      ...FILES,
      "text.malloy": `source: t is warehouse.sql("SELECT id FROM customers")`,
   });
   await server.store.deleteVersionContract(...KEY);
   const [row] = await server.environment.atStart().versions();
   await server.store.putCaptureRequests!(
      ...KEY,
      row!.contentHash,
      REQUESTS_OF_NEW_PUBLISH,
   );
   await server.warehouse.runSQL("ALTER TABLE customers RENAME id TO other");
   const { held } = await started();
   await held.captureWaiting();
   expect(shown(held)).toMatchObject({
      state: "loaded",
      files: { ...SAVED, "text.malloy": "refused" },
      missing: ["SELECT id FROM customers schema"],
   });
   const requests = await server.store.getCaptureRequests!(...KEY);
   expect(JSON.parse(requests!)).toMatchObject({ needsTypes: true });
   expect(completedFileHash(requests)).toBeUndefined();
}, 90_000);

it.each([
   ["0.30.0 or later", undefined],
   ["0.31.0 or later", true as const],
])(
   "completes the contract that its host keeps from %s, by its rule, and remembers which file that was",
   async (_release, needsTypes) => {
      await server.publish(FILES);
      const addresses = await addressesOf();
      const {
         upstreamSchemas: _,
         needsTypes: _of,
         ...rest
      } = await server.contract();
      const untyped = { ...rest, ...(needsTypes && { needsTypes }) };
      const [row] = await server.environment.atStart().versions();
      const file = path.join(
         await server.environment.atStart().folderOf(row!),
         "..",
         "contract.json",
      );
      fs.writeFileSync(file, JSON.stringify({ schema: untyped }));
      await server.store.deleteVersionContract(...KEY);
      await putContractLocation(server.db, KEY, file, row!.contentHash);
      const { held } = await started();
      expect(shown(held)).toMatchObject({ state: "loaded", bound: [] });
      await held.captureWaiting();
      expect(shown(held)).toMatchObject({ bound: addresses, missing: [] });
      expect(
         completedFileHash(await server.store.getCaptureRequests!(...KEY)),
      ).toBe(sha256Hex(fs.readFileSync(file)));
      // What it asked for says the same rule as the contract.
      const requests = JSON.parse(
         (await server.store.getCaptureRequests!(...KEY))!,
      ) as { needsTypes?: true };
      const { schema } = JSON.parse(
         (await server.store.getWholeVersionContract!(...KEY))!.file,
      ) as { schema: VersionContract };
      expect([requests.needsTypes, schema.needsTypes]).toEqual([
         needsTypes,
         needsTypes,
      ]);
      // A server that goes back to 0.30.x reads the host's as before.
      expect(await server.store.getVersionContract(...KEY)).toMatchObject({
         contractLocation: file,
      });
   },
   90_000,
);

it("counts a capture after the start as work of the server, until it ends", async () => {
   await server.publish(FILES);
   for (const by of ["start", "query"]) {
      await server.store.deleteVersionContract(...KEY);
      const compiling = Promise.withResolvers<void>();
      const goOn = Promise.withResolvers<void>();
      const { held } = await started({
         duringJob: () => {
            compiling.resolve();
            return goOn.promise;
         },
      });
      const before = backgroundWorkInFlight();
      const ended = by === "start" ? held.captureWaiting() : undefined;
      if (by === "query") held.triedByQuery(NAME);
      await compiling.promise;
      expect({ by, isCounted: backgroundWorkInFlight() > before }).toEqual({
         by,
         isCounted: true,
      });
      goOn.resolve();
      await ended;
      await held.tryNow(NAME);
      expect(shown(held)).toMatchObject({ files: SAVED, missing: [] });
      while (backgroundWorkInFlight() > before) await Bun.sleep(5);
   }
}, 90_000);
