// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A version that is being published is captured before its row is written: what that
 * row then holds of its contract is all that a later start needs.
 */

import { afterEach, beforeEach, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   BadRequestError,
   DatabaseBusyError,
   InputsRefusedError,
   ModelCompilationError,
   ServiceUnavailableError,
   internalErrorToHttpError,
} from "../../errors";
import type {
   ResourceRepository,
   Version,
} from "../../storage/DatabaseInterface";
import {
   contractServer,
   type ContractServer,
} from "../../test_helpers/contract_server";
import { NO_CHECKS } from "../../test_helpers/held_checks";
import { sha256Hex } from "../address/digest";
import { REFUSED_FILES } from "../../test_helpers/refused_files";
import { VersionMaker } from "../compile/saves/version_maker";
import { completedFileHash, asPublished } from "../inputs/capture_requests";
import { decodeContractForms } from "../inputs/contract";
import type { ReadContract } from "../inputs/named_contract";
import { PackageLoadPool } from "../package/load/package_load_pool";
import { captureNew, captureUnversioned, leftOutOfRun } from "./capture_new";
import { startVersions } from "./start_versions";

const FILES = {
   "orders.malloy": `source: orders is warehouse.table('orders') extend {
   measure: n is count()
}
#(materialize)
source: kept is orders -> { group_by: region; aggregate: n }`,
   "customers.malloy": `source: customers is warehouse.table('customers')`,
};
const KEY = ["env-1", "pkg", "2.0.0"] as const;
const LOCATION = "https://files.example.com/contract.json";

let root: string;
let server: ContractServer;
let pool: PackageLoadPool;
beforeEach(async () => {
   root = fs.mkdtempSync(path.join(os.tmpdir(), "capture-new-"));
   pool = new PackageLoadPool(1);
   server = await contractServer();
});
afterEach(async () => {
   await server.close();
   await pool.shutdown();
   fs.rmSync(root, { recursive: true, force: true });
});

const store = () => server.store as unknown as ResourceRepository;
const folder = () => path.join(root, "package");
const row = (manifestPath: string | null = null) =>
   ({
      environmentId: KEY[0],
      packageName: KEY[1],
      versionId: KEY[2],
      dirName: KEY[2],
      contentHash: "content-2",
      sourceLocation: "/src",
      description: "",
      manifestPath,
   }) as unknown as Version;

const captured = (
   files: Record<string, string>,
   of: { accepted?: boolean; named?: ReadContract; manifest?: string } = {},
   signal = new AbortController().signal,
) => {
   fs.rmSync(folder(), { recursive: true, force: true });
   fs.mkdirSync(folder(), { recursive: true });
   const manifest = JSON.stringify({ name: KEY[1], version: KEY[2] });
   const all = { ...files, "publisher.json": manifest };
   for (const [name, text] of Object.entries(all)) {
      fs.writeFileSync(path.join(folder(), name), text);
   }
   return captureNew(server.environment.atStart(), row(of.manifest), {
      folder: folder(),
      directory: path.join(root, "saves"),
      pool,
      checks: NO_CHECKS,
      signal,
      accepted: of.accepted ?? false,
      ...(of.named && { named: of.named }),
   });
};
/** What `run` throws. */
const thrownBy = (run: Promise<unknown>) =>
   run.then(
      () => undefined,
      (error: unknown) => error,
   );
/** Commits what was captured, and answers what a start then holds of the version. */
const startedAfter = async ({
   commit,
}: Awaited<ReturnType<typeof captured>>) => {
   await store().commitPublish(row() as never, () => true, {
      createPackage: true,
      ...commit,
   });
   const environment = server.environment.atStart();
   const made: string[] = [];
   const maker = new VersionMaker(pool);
   const { started } = await startVersions({
      directory: path.join(root, "saves"),
      maker: {
         make: (version: Parameters<VersionMaker["make"]>[0]) => (
            made.push(version.packageName),
            maker.make(version)
         ),
         write: maker.write.bind(maker),
      },
      bind: async () => ({ saves: [] }),
      hold: () => {},
      environments: [{ ...environment, folderOf: async () => folder() }],
      inStore: undefined,
      workers: 1,
      progress: () => {},
   });
   const [version] = started;
   return {
      made,
      key:
         version?.state === "loaded"
            ? version.record.current.compiled!.key
            : version?.state,
   };
};
const hide = () =>
   server.warehouse.runSQL("ALTER TABLE customers RENAME TO hidden");
/** `contract` as the file that a host names. */
const namedOf = (contract: unknown): ReadContract => {
   const text = `{ "schema": ${JSON.stringify(contract)} }`;
   return {
      ...decodeContractForms(JSON.parse(text)),
      text,
      hash: sha256Hex(text),
      recordedLocation: LOCATION,
   };
};

it("is whole, and a start finds its file and reads nothing", async () => {
   const capture = await captured(FILES);
   expect(capture.missing).toEqual([]);
   expect(Object.keys(capture.commit)).toEqual(["wholeContract"]);
   await server.warehouse.runSQL("DROP TABLE customers");
   await server.warehouse.runSQL("DROP TABLE orders");
   expect(await startedAfter(capture)).toEqual({
      made: [],
      key: capture.version.key!,
   });
}, 60_000);

it("is refused for an input that cannot be read or a text that does not compile, unless it is accepted", async () => {
   const broken = { ...FILES, "broken.malloy": "source: s is nothing" };
   const text = await thrownBy(captured(broken));
   expect(text).toBeInstanceOf(ModelCompilationError);
   expect((text as Error).message).toContain("nothing");
   const outside = await thrownBy(
      captured({ ...FILES, "out.malloy": 'import "../../other.malloy"' }),
   );
   expect(
      outside instanceof BadRequestError ||
         outside instanceof ModelCompilationError,
   ).toBe(true);

   await hide();
   const refused = await thrownBy(captured(FILES));
   expect(refused).toBeInstanceOf(InputsRefusedError);
   expect(
      internalErrorToHttpError(refused as Error, { log: false }),
   ).toMatchObject({ status: 424, json: { reason: "INPUTS_REFUSED" } });
   expect((refused as InputsRefusedError).findings).toMatchObject([
      {
         code: "load-table-missing",
         message: expect.stringContaining("customers"),
      },
   ]);

   const accepted = await captured(broken, { accepted: true });
   expect(accepted.missing.map(({ asked }) => asked)).toEqual(["customers"]);
   const { captureRequests } = accepted.commit;
   expect(accepted.commit).toEqual({ captureRequests });
   // It is published on this release all the same.
   expect(asPublished({}, captureRequests!).isNewPublish).toBe(true);
   // What it names does not make it one that is accepted.
   const manifest = "/m.json";
   expect(await thrownBy(captured(FILES, { manifest }))).toBeInstanceOf(
      InputsRefusedError,
   );
   const placed = await captured(broken, { manifest, accepted: true });
   expect(placed.commit).toEqual({ captureRequests });
}, 60_000);

it("waits, and is not refused, when the database had no room for a read", async () => {
   const read = server.warehouse.runSQL;
   server.warehouse.runSQL = function (sql, options) {
      return /\bcustomers\b/.test(sql)
         ? Promise.reject(new Error("sorry, too many clients already"))
         : read.call(this, sql, options);
   };
   server.forgetSchemas();
   try {
      const refused = await thrownBy(captured(FILES));
      expect(refused).toBeInstanceOf(DatabaseBusyError);
      expect((refused as Error).message).toContain("too many clients");
      const { missing } = await captured(FILES, { accepted: true });
      expect(missing.map(({ asked }) => asked)).toEqual(["customers"]);
   } finally {
      server.warehouse.runSQL = read;
      server.forgetSchemas();
   }
   expect((await captured(FILES)).missing).toEqual([]);
}, 60_000);

it("goes by the contract that its host names, and completes one that lacks something", async () => {
   const { commit } = await captured(FILES);
   const contract = JSON.parse(commit.wholeContract!.text);
   await hide();

   const named = namedOf(contract);
   const whole = await captured(FILES, { named, accepted: true });
   expect(whole.commit).toMatchObject({
      namedContract: {
         file: named.text,
         hash: named.hash,
         location: LOCATION,
         inputsHash: whole.version.key ? expect.any(String) : null,
      },
   });
   expect(whole.commit.wholeContract).toBeUndefined();

   const lacking = namedOf({
      ...contract,
      inputs: contract.inputs.filter(
         ({ handle }: { handle: string }) => !handle.includes("customers"),
      ),
   });
   const partly = await captured(FILES, { named: lacking, accepted: true });
   expect(partly.commit).toMatchObject({
      namedContract: { hash: lacking.hash, inputsHash: null },
   });
   expect(partly.missing).toHaveLength(1);
   const { needsTypes: _new, ...lacking030 } = lacking.contract;
   for (const file of [lacking, namedOf(lacking030)]) {
      const strictly = await thrownBy(captured(FILES, { named: file }));
      expect(strictly).toBeInstanceOf(InputsRefusedError);
   }

   await server.warehouse.runSQL("ALTER TABLE hidden RENAME TO customers");
   const completed = await captured(FILES, { named: lacking, accepted: true });
   expect(completed.missing).toEqual([]);
   expect(completed.commit.contractLocation).toBe(LOCATION);
   expect(completed.commit.namedContract).toBeUndefined();
   expect(completedFileHash(completed.commit.wholeContract!.requests!)).toBe(
      lacking.hash,
   );
   await startedAfter(completed);
   const kept = await server.store.getWholeVersionContract!(...KEY);
   expect(kept).toMatchObject({ named: false });

   // One that 0.30.x wrote keeps the rule for its addresses, whoever sends it now.
   const { needsTypes: _, ...before } = contract;
   const old = await captured(FILES, {
      named: namedOf(before),
      accepted: true,
   });
   const requests =
      old.commit.captureRequests ?? old.commit.wholeContract?.requests ?? null;
   expect(asPublished({}, requests).isNewPublish).toBeUndefined();
}, 90_000);

it("does not refuse an accepted version for what a text holds", async () => {
   const files = {
      ...FILES,
      "text.malloy": `source: text is warehouse.sql("""SELECT 'host=db.example.com password=hunter22' AS a""")`,
   };
   const manifest = "/m.json";
   const refused = await thrownBy(captured(files, { manifest }));
   expect(refused).toBeInstanceOf(InputsRefusedError);
   const { findings } = refused as InputsRefusedError;
   expect(JSON.stringify(findings)).not.toContain("hunter22");
   // A host places it so on a server that has nothing of it yet, with a manifest or,
   // where nothing was built, with none. This manifest cannot be read, so nothing says
   // which release built the tables, and the contract waits.
   for (const [of, kept] of [
      [{ manifest }, "captureRequests"],
      [{}, "wholeContract"],
   ] as const) {
      const placed = await captured(files, { ...of, accepted: true });
      expect(placed.missing).toEqual([]);
      expect(Object.keys(placed.commit)).toEqual([kept]);
   }
}, 60_000);

it("is refused for what no load may serve, accepted or not", async () => {
   for (const [text, why] of Object.values(REFUSED_FILES)) {
      const files = { ...FILES, "refused.malloy": text };
      for (const accepted of [false, true]) {
         const refused = await thrownBy(captured(files, { accepted }));
         expect(
            refused instanceof BadRequestError ||
               refused instanceof InputsRefusedError,
         ).toBe(true);
         expect((refused as Error).message).toContain(why);
      }
   }
}, 60_000);

it("ends with its signal, and writes nothing", async () => {
   const cancelled = new Error("cancelled");
   const ends = new AbortController();
   const running = thrownBy(captured(FILES, {}, ends.signal));
   ends.abort(cancelled);
   expect(await running).toBe(cancelled);
}, 60_000);

it("answers 503 for a publish whose worker is gone, and the reason of one that is stopped", async () => {
   const stop = new AbortController();
   const reason = new Error("stopped");
   stop.abort(reason);
   expect(await thrownBy(captured(FILES, {}, stop.signal))).toBe(reason);
   await pool.shutdown();
   const gone = await thrownBy(captured(FILES));
   expect(gone).toBeInstanceOf(ServiceUnavailableError);
   expect(internalErrorToHttpError(gone as Error).status).toBe(503);
});

const LOGIN = 'password authentication failed for user "reader"';

it("says a rejected login once in the text of a run's left-out file, counts that file's inputs, and says to run again", () => {
   const missing = ["orders", "customers", "elsewhere"].map((asked) => ({
      connectionName: "warehouse",
      kind: "table" as const,
      asked,
      lacks: "schema" as const,
      reason: "table_unreadable" as const,
      detail: `Error fetching schema for ${asked}: ${LOGIN}`,
   }));
   const [file, ...others] = leftOutOfRun({
      saves: {
         made: [
            {
               path: "orders.malloy",
               state: "refused",
               inputs: [
                  { kind: "table", connection: "warehouse", name: "orders" },
                  { kind: "table", connection: "warehouse", name: "customers" },
               ],
            },
         ],
      },
      missing,
   } as never);
   expect(others).toEqual([]);
   expect(file).toEqual({
      path: "orders.malloy",
      why: `Connection warehouse could not sign in to its database, which rejected its login. (load-table-missing) 2 inputs read through it were not read. Check the credentials of the connection, and run again. The database said: Error fetching schema for orders: ${LOGIN}`,
      doesNotCompile: false,
      canRetry: true,
   });
});

it("refuses a reload once for a connection whose login the database rejected, and says to reload", async () => {
   fs.mkdirSync(folder(), { recursive: true });
   const manifest = JSON.stringify({ name: KEY[1] });
   for (const [name, text] of Object.entries({
      ...FILES,
      "publisher.json": manifest,
   })) {
      fs.writeFileSync(path.join(folder(), name), text);
   }
   const warehouse = server.warehouse as unknown as {
      fetchSchemaForTables(tables: Record<string, string>): Promise<unknown>;
   };
   warehouse.fetchSchemaForTables = async (tables) => ({
      schemas: {},
      errors: Object.fromEntries(
         Object.keys(tables).map((key) => [key, LOGIN]),
      ),
   });
   server.forgetSchemas();
   const refused = await thrownBy(
      captureUnversioned(server.environment.atStart(), row(), {
         folder: folder(),
         directory: path.join(root, "saves"),
         pool,
         checks: NO_CHECKS,
         signal: new AbortController().signal,
         lackedBefore: [],
      }),
   );
   expect(refused).toBeInstanceOf(InputsRefusedError);
   expect((refused as InputsRefusedError).findings).toMatchObject([
      {
         code: "load-table-missing",
         cause: "connection",
         message:
            "Connection warehouse could not sign in to its database, which rejected its login.",
         why: `2 inputs read through it were not read. Check the credentials of the connection, and reload the package. The database said: ${LOGIN}`,
      },
   ]);
}, 60_000);
