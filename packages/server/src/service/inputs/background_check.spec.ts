// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * When a published version's inputs are checked (docs/inputs.md, §4): in
 * the background once it serves, on a reload and after a connection edit;
 * and what the store keeps of the check, which the next load starts from.
 */

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import type { EnvironmentStore } from "../server_root/environment_store";
import {
   EnvironmentNotFoundError,
   internalErrorToHttpError,
   SourceRefusedError,
} from "../../errors";
import { PackageController } from "../../controller/package.controller";
import type {
   ResourceRepository,
   VersionContractStore,
} from "../../storage/DatabaseInterface";
import type { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import {
   type QueryCommand,
   QueryUseCase,
   REST_QUERY_OPTIONS,
} from "../../usecases/query";
import { QuerySlots } from "../query/query_concurrency";
import type { PackageLookup } from "../server_root/environment_ports";
import { inputChecksSettled } from "../../test_helpers/input_checks";
import { testRetrieval } from "../../test_helpers/test_retrieval";
import { pollUntil } from "../../test_helpers/poll";
import {
   usePackageLoadPool,
   writePackageFiles,
} from "../../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../test_helpers/temp_storage";
import { parsePackageName, VersionRef } from "../core/identity";
import { Environment } from "../environment/environment";
import type { InputCheckQueue } from "../environment/input_check_queue";
import { ExtractBinder } from "../extracts/extract_binding";
import {
   waitUnlessAborted,
   withPackageLoadDeadline,
} from "../sessions/package_load_deadline";
import { currentSessionScope } from "../sessions/scope";
import { Package } from "../package/package";
import { getPackageLoadPool } from "../package/load/package_load_pool";
import * as bindingCheck from "../package/load/run_binding_check";
import { unrecordedAudit } from "../governance/access_record";
import { statusFinding } from "./binding_check";
import { decodeCheckState } from "./check_state";
import { markRecorded } from "./verdict";

usePackageLoadPool();

const ENV_ID = "env-1";
const PKG = "sales";
const V = "1.0.0";
const AS_PUBLISHED = "id,label,extra\n1,a,x\n";
const COLUMN_GONE = "id,label\n1,a\n";

let root: string;
let envPath: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let store: VersionContractStore;
const opened: Environment[] = [];

beforeEach(async () => {
   ({ root, envPath, db, repo } = await openTempStorage("background-check-", {
      id: ENV_ID,
      name: "testEnv",
   }));
   store = repo as VersionContractStore;
});

afterEach(async () => {
   for (const env of opened.splice(0)) await env.closeAllConnections();
   await disposeTempStorage({ db, root });
});

/** A server's environment over the same store: a second one is a restart. */
async function server(): Promise<Environment> {
   const env = await Environment.create("testEnv", envPath, []);
   env.bindVersions(repo, ENV_ID, {
      downloaderFor: (_packageName, location) => async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
      contracts: store,
   });
   opened.push(env);
   return env;
}

/** Publish the version, its table as the contract says, and stop that server. */
async function published(
   model = "source: t is duckdb.table('data/t.csv')\n",
   csv = AS_PUBLISHED,
): Promise<void> {
   const dir = path.join(root, "source");
   writePackageFiles(
      dir,
      {
         "data/t.csv": csv,
         "model.malloy": model,
      },
      { manifest: { name: PKG, version: V } },
   );
   const env = await server();
   await env.getVersionService()!.publish(
      PKG,
      async (stagingPath) => {
         await fs.promises.cp(dir, stagingPath, { recursive: true });
      },
      { sourceLocation: dir, promotion: "on-publish" },
   );
   await inputChecksSettled(env, PKG, V);
   await env.closeAllConnections();
}

/** Write the table the version reads. */
function table(text: string): void {
   fs.writeFileSync(path.join(envPath, PKG, V, "data", "t.csv"), text);
}

/** The version as its first request finds it: loaded, whatever its check has found. */
function load(env: Environment): Promise<Package> {
   return env.getPackage(parsePackageName(PKG), false, {
      versionId: VersionRef.parse(V),
   });
}

async function stored() {
   const row = await store.getVersionInputChecks(ENV_ID, PKG, V);
   return row && decodeCheckState(row.checkState);
}

/** Holds every check of inputs until `release`. */
function heldChecks() {
   const original = bindingCheck.runBindingCheck;
   let release!: () => void;
   const gate = new Promise<void>((resolve) => (release = resolve));
   const spy = spyOn(bindingCheck, "runBindingCheck").mockImplementation(
      async (job) => {
         await gate;
         return original(job);
      },
   );
   return { spy, release };
}

/** Re-checks on the timer come at once. */
function quickTimer(env: Environment): void {
   Object.assign(env as unknown as Record<string, number>, {
      refusedRecheckBaseMs: 50,
      refusedRecheckMaxMs: 50,
   });
}

/** A check that could read none of the version's inputs. */
function unfinishedChecks() {
   const original = bindingCheck.runBindingCheck;
   return spyOn(bindingCheck, "runBindingCheck").mockImplementation((job) =>
      original({ ...job, deadline: performance.now() - 1 }),
   );
}

describe("a published version loaded after a restart", () => {
   it("serves before its check ends, refuses new drift once it does, and from the first answer after the next restart", async () => {
      await published();
      table(COLUMN_GONE);
      const env = await server();
      const { spy, release } = heldChecks();
      try {
         const loaded = await load(env);
         expect(loaded.refusedInputCount()).toBe(0);
         expect(loaded.getInputFindings()).toEqual([]);
         release();
         await inputChecksSettled(env, PKG, V);
         // The same copy: the check loaded nothing.
         expect(env.getVersionService()!.cache.peek(PKG, V)).toBe(loaded);
         expect(loaded.refusedInputCount()).toBe(1);
      } finally {
         release();
         spy.mockRestore();
      }
      expect((await stored())?.verdicts?.map((v) => v.verdict)).toEqual([
         "refused",
      ]);
      await env.closeAllConnections();

      const held = heldChecks();
      try {
         const restarted = await load(await server());
         expect(restarted.refusedInputCount()).toBe(1);
         expect(restarted.getInputFindings().map((f) => f.code)).toContain(
            "load-type-field-missing",
         );
      } finally {
         held.release();
         held.spy.mockRestore();
      }
   });

   it("heals what the stored check refused once a check passes, and stores that", async () => {
      await published();
      table(COLUMN_GONE);
      const first = await server();
      await load(first);
      await inputChecksSettled(first, PKG, V);
      await first.closeAllConnections();
      table(AS_PUBLISHED);
      const env = await server();
      const loaded = await load(env);
      await inputChecksSettled(env, PKG, V);
      expect(loaded.refusedInputCount()).toBe(0);
      expect((await stored())?.findings).toEqual([]);
   });

   it("keeps the stored refusal when its check cannot finish, and checks again until one does", async () => {
      await published();
      table(COLUMN_GONE);
      const first = await server();
      await load(first);
      await inputChecksSettled(first, PKG, V);
      await first.closeAllConnections();
      table(AS_PUBLISHED);

      const env = await server();
      quickTimer(env);
      const unfinished = unfinishedChecks();
      const loaded = await load(env);
      await inputChecksSettled(env, PKG, V);
      try {
         expect(loaded.refusedInputCount()).toBe(1);
         expect(loaded.getInputFindings().map((f) => f.code)).toContain(
            "load-check-incomplete",
         );
         expect((await stored())?.verdicts?.map((v) => v.verdict)).toEqual([
            "refused",
         ]);
      } finally {
         unfinished.mockRestore();
      }
      // The timer's check reads the table, back as published.
      expect(
         await pollUntil(() => loaded.refusedInputCount() === 0, 20_000),
      ).toBe(true);
   }, 60_000);

   it("retries a check that never finished though nothing is refused, and refuses the drift it then reads", async () => {
      await published();
      const env = await server();
      quickTimer(env);
      const unfinished = unfinishedChecks();
      const loaded = await load(env);
      await inputChecksSettled(env, PKG, V);
      expect(loaded.inputCheckUnfinished()).toBe(true);
      expect(loaded.refusedInputCount()).toBe(0);
      // Retyped while the database was down; no reload, edit or query follows.
      table("id,label,extra\nnone,a,x\n");
      unfinished.mockRestore();
      expect(
         await pollUntil(() => !loaded.inputCheckUnfinished(), 20_000),
      ).toBe(true);
      expect(loaded.refusedInputCount()).toBe(1);
      expect(loaded.getInputFindings().map((f) => f.code)).toContain(
         "load-type-field-mismatch",
      );
   }, 60_000);

   it("keeps what it read of the tables when the extracts could not be described, and checks again until they are", async () => {
      await published();
      table(COLUMN_GONE);
      const env = await server();
      quickTimer(env);
      const describes = spyOn(
         ExtractBinder.prototype,
         "describeOrigins",
      ).mockRejectedValue(new Error("the catalog did not attach"));
      try {
         const loaded = await load(env);
         await inputChecksSettled(env, PKG, V);
         expect(loaded.refusedInputCount()).toBe(1);
         expect((await stored())?.verdicts?.map((v) => v.verdict)).toEqual([
            "refused",
         ]);
         expect(loaded.inputCheckUnfinished()).toBe(true);
         describes.mockRestore();
         expect(
            await pollUntil(() => !loaded.inputCheckUnfinished(), 20_000),
         ).toBe(true);
         expect(loaded.refusedInputCount()).toBe(1);
      } finally {
         describes.mockRestore();
      }
   }, 60_000);

   it("runs again on the timer after a check that failed", async () => {
      await published();
      table(COLUMN_GONE);
      const env = await server();
      quickTimer(env);
      const read = spyOn(
         Package.prototype,
         "readInputCheck",
      ).mockRejectedValueOnce(new Error("broken"));
      try {
         const loaded = await load(env);
         await inputChecksSettled(env, PKG, V);
         expect(loaded.refusedInputCount()).toBe(0);
         expect(
            await pollUntil(() => loaded.refusedInputCount() === 1, 20_000),
         ).toBe(true);
         expect(loaded.inputCheckUnfinished()).toBe(false);
      } finally {
         read.mockRestore();
      }
   }, 60_000);

   it("starts from no check of other content, and none it cannot read", async () => {
      await published();
      table(COLUMN_GONE);
      const first = await server();
      await load(first);
      await inputChecksSettled(first, PKG, V);
      await first.closeAllConnections();
      const row = (await store.getVersionInputChecks(ENV_ID, PKG, V))!;
      for (const damaged of [
         { ...row, contentHash: "other" },
         { ...row, checkState: "{" },
      ]) {
         const read = spyOn(store, "getVersionInputChecks").mockResolvedValue(
            damaged,
         );
         const held = heldChecks();
         try {
            const env = await server();
            expect((await load(env)).refusedInputCount()).toBe(0);
            held.release();
            await inputChecksSettled(env, PKG, V);
            await env.closeAllConnections();
         } finally {
            held.release();
            held.spy.mockRestore();
            read.mockRestore();
         }
      }
   });

   it("loads and checks when the store of checks fails", async () => {
      await published();
      table(COLUMN_GONE);
      const failing = [
         spyOn(store, "getVersionInputChecks").mockRejectedValue(
            new Error("store down"),
         ),
         spyOn(store, "putVersionInputChecks").mockRejectedValue(
            new Error("store down"),
         ),
      ];
      try {
         const env = await server();
         const loaded = await load(env);
         await inputChecksSettled(env, PKG, V);
         expect(loaded.refusedInputCount()).toBe(1);
      } finally {
         for (const spy of failing) spy.mockRestore();
      }
   });
});

describe("a version published on an earlier DuckDB, loaded before its check runs", () => {
   /** The store as 0.29.6 left it: its contract, and no check. `rename` writes a column's name as it was. */
   async function publishedOnDuckdb1(
      model?: string,
      csv?: string,
      rename: (name: string) => string = (name) => name,
   ): Promise<void> {
      await published(model, csv);
      const row = (await store.getVersionContract(ENV_ID, PKG, V))!;
      const contract = {
         ...JSON.parse(row.contract!, (key, value) =>
            key === "name" ? rename(value) : value,
         ),
         capturedBy: { publisher: "0.29.6" },
      };
      spies.push(
         spyOn(store, "getVersionContract").mockResolvedValue({
            ...row,
            contract: JSON.stringify(contract),
         }),
         spyOn(store, "getVersionInputChecks").mockResolvedValueOnce(null),
      );
   }
   const spies: { mockRestore(): void }[] = [];
   afterEach(() => {
      for (const spy of spies.splice(0)) spy.mockRestore();
   });
   const answer = async (
      loaded: Package,
      query = "run: t -> { group_by: id }",
   ) => {
      try {
         await loaded.getModel("model.malloy")!.runQuery(unrecordedAudit(), {
            query,
         });
         return "rows";
      } catch (error) {
         const { status, json } = internalErrorToHttpError(error as Error, {
            log: false,
         });
         refusals.push(json);
         return [status, json.reason, json.finding?.code, json.retry];
      }
   };
   /** Each refusal `answer` got, whole. */
   const refusals: unknown[] = [];
   const HELD = [409, "SOURCE_REFUSED", "load-check-incomplete", "same_target"];

   it("answers a refusal to retry until the check ends, then rows, and rows at once after the next restart", async () => {
      await publishedOnDuckdb1();
      const env = await server();
      const { spy, release } = heldChecks();
      try {
         const loaded = await load(env);
         expect(await answer(loaded)).toEqual(HELD);
         release();
         await inputChecksSettled(env, PKG, V);
         expect(await answer(loaded)).toBe("rows");
         expect(loaded.getInputFindings()).toEqual([]);
      } finally {
         release();
         spy.mockRestore();
      }
      await env.closeAllConnections();
      const held = heldChecks();
      try {
         expect(await answer(await load(await server()))).toBe("rows");
      } finally {
         held.release();
         held.spy.mockRestore();
      }
   });

   it("ends the check, and says to change the SQL, where DuckDB refuses it", async () => {
      // `seen` is text to the release that published it, a TIMESTAMPTZ to this one.
      await publishedOnDuckdb1(
         `source: t is duckdb.sql("""SELECT id, CASE WHEN id = 1 THEN seen ELSE 'gold'::ENUM('gold', 'silver') END AS d, 'plainword' AS w FROM 'data/t.csv'""")\nsource: joins is duckdb.sql("SELECT 1 AS id") extend { join_one: t on t.id = id }\n`,
         "id,seen\n1,a\n",
      );
      table("id,seen\n1,2024-01-02 03:04+00\n");
      const env = await server();
      const loaded = await load(env);
      await inputChecksSettled(env, PKG, V);
      const REFUSED = [409, "SOURCE_REFUSED", "load-sql-refused", "none"];
      expect(await answer(loaded)).toEqual(REFUSED);
      expect(await answer(loaded, "run: joins -> { group_by: t.id }")).toEqual(
         REFUSED,
      );
      // DuckDB's error names the ENUM's values and quotes the SQL: for the log.
      const findings = loaded.getInputFindings();
      expect(findings[0].why).toContain("ENUM('gold', 'silver')");
      const told = JSON.stringify([findings.map(statusFinding), refusals]);
      expect(told).toContain("publish the package again");
      expect(told).not.toMatch(/gold|plainword|ENUM/);
   });

   const SUM = [
      `source: t is duckdb.sql("SELECT id, sum(label) AS total FROM 'data/t.csv' GROUP BY id")\n`,
      "id,label\n1,2\n",
   ] as const;
   for (const [on, publish] of [
      ["this DuckDB", () => published(...SUM)],
      [
         "DuckDB 1.x, and read here since",
         async () => {
            await publishedOnDuckdb1(...SUM);
            const env = await server();
            await load(env);
            await inputChecksSettled(env, PKG, V);
            await env.closeAllConnections();
         },
      ],
   ] as const) {
      it(`answers again as soon as the data is back, where only the data made the SQL fail: published on ${on}`, async () => {
         await publish();
         // No row yet: DuckDB reads each column as text, and sums none.
         table("id,label\n");
         // Two checks fail so: the input stays one that has been read here.
         for (let restart = 0; restart < 2; restart++) {
            const env = await server();
            const loaded = await load(env);
            await inputChecksSettled(env, PKG, V);
            expect(loaded.refusedInputCount()).toBe(0);
            if (restart === 1) {
               table("id,label\n1,2\n");
               expect(await answer(loaded)).toBe("rows");
            }
            await env.closeAllConnections();
         }
      });
   }

   it("refuses SQL whose first check here fails so, until a check reads it", async () => {
      await publishedOnDuckdb1(...SUM);
      table("id,label\n");
      const env = await server();
      const loaded = await load(env);
      await inputChecksSettled(env, PKG, V);
      expect((await answer(loaded))[2]).toBe("load-sql-refused");
      table("id,label\n1,2\n");
      const checked = await env.recheckVersion(PKG, V, "route");
      expect(await answer(checked)).toBe("rows");
   });

   /** A query through the use case REST and MCP share, and the slots it takes. */
   function asking(env: Environment) {
      const slots = new QuerySlots();
      const queries = new QueryUseCase(
         { getEnvironment: async () => env } as unknown as PackageLookup,
         slots,
      );
      const ask = (over: Partial<QueryCommand> = {}) =>
         queries
            .run(
               {
                  environmentName: "testEnv",
                  packageName: PKG,
                  modelPath: "model.malloy",
                  query: "run: t -> { group_by: id }",
                  version: VersionRef.parse(V),
                  identity: {},
                  ...over,
               },
               { ...REST_QUERY_OPTIONS, shape: "compact", querySlotLabel: "q" },
               () => "rows",
            )
            .catch((error: unknown) => {
               if (!(error instanceof SourceRefusedError)) throw error;
               return error.finding.code;
            });
      return { slots, ask };
   }

   /** Whether `waiting` is still waiting after `ms`. */
   const waits = (waiting: Promise<unknown>, ms = 300) =>
      Promise.race([
         waiting.then(() => false),
         new Promise<true>((resolve) => setTimeout(() => resolve(true), ms)),
      ]);

   it("makes a query wait for the one check that runs, holding no slot, then answers it", async () => {
      await publishedOnDuckdb1();
      const env = await server();
      const { spy, release } = heldChecks();
      try {
         await load(env);
         const { slots, ask } = asking(env);
         const asked = Promise.all([ask(), ask(), ask()]);
         expect(await waits(asked)).toBe(true);
         expect(slots.active).toBe(0);
         release();
         expect(await asked).toEqual(["rows", "rows", "rows"]);
         expect(spy.mock.calls).toHaveLength(1);
         expect(slots.active).toBe(0);
      } finally {
         release();
         spy.mockRestore();
      }
   });

   it("refuses the waiting query for what the check found, or as before when it read nothing", async () => {
      await publishedOnDuckdb1();
      table(COLUMN_GONE.replace("id", "other"));
      const env = await server();
      const { spy, release } = heldChecks();
      try {
         await load(env);
         const asked = asking(env).ask();
         expect(await waits(asked)).toBe(true);
         release();
         expect(await asked).toBe("load-type-field-missing");
      } finally {
         release();
         spy.mockRestore();
      }
      await env.closeAllConnections();
      spies.push(
         spyOn(store, "getVersionInputChecks").mockResolvedValue(null),
         unfinishedChecks(),
      );
      const next = await server();
      await load(next);
      const started = performance.now();
      expect(await asking(next).ask()).toBe("load-check-incomplete");
      await inputChecksSettled(next, PKG, V);
      // Its check has ended, so nothing is waited for.
      expect(await asking(next).ask()).toBe("load-check-incomplete");
      expect(performance.now() - started).toBeLessThan(4_000);
   });

   it("answers an error for a column DuckDB now names otherwise, never another column's rows, and then says what to write", async () => {
      await publishedOnDuckdb1(
         `source: t is duckdb.sql("""SELECT id, trim(n) FROM (VALUES (1, ' a ')) v(id, n)""")\n`,
         undefined,
         (name) => (name === '"trim"(n)' ? `main.${name}` : name),
      );
      const env = await server();
      const { spy, release } = heldChecks();
      try {
         const loaded = await load(env);
         const unnamed = 'run: t -> { group_by: `main."trim"(n)` }';
         expect(loaded.refusedInputCount()).toBe(0);
         expect(await answer(loaded)).toBe("rows");
         for (const query of [unnamed, "run: t -> { select: * }"]) {
            expect((await answer(loaded, query))[0]).toBe(400);
         }
         release();
         await inputChecksSettled(env, PKG, V);
         expect((await answer(loaded))[2]).toBe("load-type-field-missing");
         expect(loaded.getInputFindings()[0].why).toContain(
            "give the expression a name, as in `trim(name) AS name`",
         );
      } finally {
         release();
         spy.mockRestore();
      }
   });

   it("stops waiting when the client goes away, or the query's own time is up", async () => {
      await publishedOnDuckdb1();
      const env = await server();
      const { spy, release } = heldChecks();
      try {
         const loaded = await load(env);
         const { ask } = asking(env);
         const client = new AbortController();
         const left = ask({ clientSignal: client.signal });
         expect(await waits(left)).toBe(true);
         client.abort();
         expect(await waits(left, 1_000)).toBe(false);
         expect(await waits(ask({ timeoutMs: 1_000 }), 3_000)).toBe(false);
         release();
         await inputChecksSettled(env, PKG, V);
         expect(await loaded.firstInputCheck(undefined)).toBe(false);
      } finally {
         release();
         spy.mockRestore();
      }
   });

   it("keeps refusing while no check can read the file, and answers on the timer's next one that does", async () => {
      await publishedOnDuckdb1();
      const env = await server();
      quickTimer(env);
      const unfinished = unfinishedChecks();
      try {
         const loaded = await load(env);
         await inputChecksSettled(env, PKG, V);
         expect(await answer(loaded)).toEqual(HELD);
         unfinished.mockRestore();
         expect(
            await pollUntil(() => loaded.refusedInputCount() === 0, 20_000),
         ).toBe(true);
         expect(await answer(loaded)).toBe("rows");
      } finally {
         unfinished.mockRestore();
      }
   }, 60_000);

   it("waits for its own check, whatever a host's record says of the input", async () => {
      await publishedOnDuckdb1();
      const env = await server();
      const { spy, release } = heldChecks();
      try {
         const loaded = await load(env);
         const [[key, verdict]] = [...loaded.getInputVerdicts()!];
         const { connectionName, handle } = verdict;
         loaded.applyRecordedVerdicts(
            new Map([
               [
                  key,
                  markRecorded({
                     connectionName,
                     handle,
                     verdict: "bound",
                     reason: "runtime-default",
                     findings: [],
                     at: new Date().toISOString(),
                  }),
               ],
            ]),
            new Date(),
         );
         expect(await answer(loaded)).toEqual(HELD);
         // One it refuses first, then lifts, is held as before.
         const recorded = (verdict: "refused" | "bound") =>
            loaded.applyRecordedVerdicts(
               new Map([[key, markRecorded(hosts(verdict))]]),
               new Date(),
            );
         const hosts = (at: "refused" | "bound") => ({
            connectionName,
            handle,
            verdict: at,
            reason: at === "bound" ? ("runtime-default" as const) : at,
            findings:
               at === "bound"
                  ? []
                  : [{ ...verdict.findings[0], code: "load-table-missing" }],
            at: new Date().toISOString(),
         });
         recorded("refused");
         expect((await answer(loaded))[2]).toBe("load-table-missing");
         const contents = loaded.getModel("model.malloy")!.getModelDef()!
            .contents;
         const build = () =>
            loaded.buildRefusal("t", contents.t, { contents })?.finding.code;
         expect(build()).toBe("load-check-incomplete");
         recorded("bound");
         expect(build()).toBe("load-check-incomplete");
         expect(await answer(loaded)).toEqual(HELD);
         release();
         await inputChecksSettled(env, PKG, V);
         expect(await answer(loaded)).toBe("rows");
      } finally {
         release();
         spy.mockRestore();
      }
   });

   it("judges once more when the wait runs out", async () => {
      await publishedOnDuckdb1();
      const env = await server();
      const { spy, release } = heldChecks();
      try {
         const loaded = await load(env);
         const wait = spyOn(loaded, "firstInputCheck").mockImplementation(
            async () => {
               release();
               await inputChecksSettled(env, PKG, V);
               return false;
            },
         );
         expect(await asking(env).ask()).toBe("rows");
         expect(wait).toHaveBeenCalledTimes(1);
      } finally {
         release();
         spy.mockRestore();
      }
   });

   it("lets a waiting query go when the copy it waits on is closed", async () => {
      await publishedOnDuckdb1();
      const env = await server();
      const { spy, release } = heldChecks();
      try {
         const waiting = (await load(env)).firstInputCheck(undefined);
         expect(await waits(waiting)).toBe(true);
         const closed = env.closeAllConnections();
         expect(await waits(waiting, 2_000)).toBe(false);
         release();
         await closed;
      } finally {
         release();
         spy.mockRestore();
      }
   });
});

describe("a load that finds no contract, after a check refused an input", () => {
   /** Published with its contract at a host's location; the column gone, and that refused and stored. */
   async function refusedUnderLocation(): Promise<{
      location: string;
      contract: string;
   }> {
      await published();
      const row = (await store.getVersionContract(ENV_ID, PKG, V))!;
      const contract = JSON.stringify({ schema: JSON.parse(row.contract!) });
      const location = path.join(envPath, "contract.json");
      fs.writeFileSync(location, contract);
      await repo.markVersionHostOwned(ENV_ID, PKG, V);
      await store.setVersionContractLocation(
         ENV_ID,
         PKG,
         V,
         location,
         row.contentHash,
      );
      table(COLUMN_GONE);
      const env = await server();
      expect((await load(env)).getInputContract()).toBeDefined();
      await inputChecksSettled(env, PKG, V);
      expect((await verdicts()) ?? []).toEqual(["refused"]);
      await env.closeAllConnections();
      return { location, contract };
   }
   const verdicts = async () =>
      (await stored())?.verdicts?.map((v) => v.verdict);

   it("refuses nothing itself, and leaves the stored refusal for the next load with the contract", async () => {
      const { location, contract } = await refusedUnderLocation();
      const before = await stored();
      fs.rmSync(location);
      const env = await server();
      const unheld = await load(env);
      await inputChecksSettled(env, PKG, V);
      expect(unheld.getInputContract()).toBeUndefined();
      expect(unheld.refusedInputCount()).toBe(0);
      expect(await verdicts()).toEqual(["refused"]);
      expect((await stored())?.checkedAt).toBe(before!.checkedAt);

      // The next load, on this server and after a restart alike.
      fs.writeFileSync(location, contract);
      const unfinished = unfinishedChecks();
      try {
         const held = await env.recheckVersion(PKG, V, "route");
         expect(held).not.toBe(unheld);
         expect(held.refusedInputCount()).toBe(1);
         await env.closeAllConnections();
         expect((await load(await server())).refusedInputCount()).toBe(1);
      } finally {
         unfinished.mockRestore();
      }
   });

   it("is cleared by the check after that load, once the table is repaired", async () => {
      const { location, contract } = await refusedUnderLocation();
      fs.rmSync(location);
      const env = await server();
      await load(env);
      await inputChecksSettled(env, PKG, V);
      await env.closeAllConnections();
      fs.writeFileSync(location, contract);
      table(AS_PUBLISHED);
      const next = await server();
      const loaded = await load(next);
      await inputChecksSettled(next, PKG, V);
      expect(loaded.refusedInputCount()).toBe(0);
      expect(await verdicts()).toEqual(["bound"]);
   });

   it("writes nothing when the store cannot say what it holds", async () => {
      const { location } = await refusedUnderLocation();
      fs.rmSync(location);
      const env = await server();
      const read = spyOn(store, "getVersionInputChecks").mockRejectedValue(
         new Error("store down"),
      );
      try {
         await load(env);
         await inputChecksSettled(env, PKG, V);
      } finally {
         read.mockRestore();
      }
      expect(await verdicts()).toEqual(["refused"]);
   });
});

describe("a check the store could not take", () => {
   it("is what the next load starts from, not the older one stored", async () => {
      await published();
      const env = await server();
      await load(env);
      await inputChecksSettled(env, PKG, V);
      table(COLUMN_GONE);
      const put = spyOn(store, "putVersionInputChecks").mockRejectedValue(
         new Error("store down"),
      );
      try {
         await env.recheckVersion(PKG, V, "reload");
      } finally {
         put.mockRestore();
      }
      expect((await stored())?.verdicts?.map((v) => v.verdict)).toEqual([
         "bound",
      ]);
      env.getVersionService()!.cache.evict(PKG, V);
      const { spy, release } = heldChecks();
      try {
         expect((await load(env)).refusedInputCount()).toBe(1);
         release();
         await inputChecksSettled(env, PKG, V);
      } finally {
         release();
         spy.mockRestore();
      }
      expect((await stored())?.verdicts?.map((v) => v.verdict)).toEqual([
         "refused",
      ]);
   });
});

describe("a check whose caller goes away", () => {
   /**
    * Checks whose reads stop with their caller, as the session broker's do;
    * the first `cut` find no time left. Each waits for `release` first.
    */
   function brokeredChecks(cut: number) {
      const original = bindingCheck.runBindingCheck;
      const { promise: gate, resolve: release } = Promise.withResolvers<void>();
      const spy = spyOn(bindingCheck, "runBindingCheck").mockImplementation(
         async (job) => {
            const late = spy.mock.calls.length <= cut;
            await gate;
            return original(
               late || currentSessionScope()?.signal?.aborted
                  ? { ...job, deadline: performance.now() - 1 }
                  : job,
            );
         },
      );
      return { spy, release };
   }

   /** A reload a client abandons, as the controller runs one. */
   function reloadUntil(env: Environment, client: AbortSignal) {
      return withPackageLoadDeadline(
         PKG,
         () =>
            waitUnlessAborted(
               undefined,
               env.recheckVersion(PKG, V, "reload"),
               () => undefined,
            ),
         { disconnect: client, startedAt: performance.now() },
      ).catch((error: unknown) => error);
   }

   it("is run again on the timer, which the caller's cancel does not reach", async () => {
      await published();
      const env = await server();
      const loaded = await load(env);
      await inputChecksSettled(env, PKG, V);
      quickTimer(env);
      table(COLUMN_GONE);
      const { spy, release } = brokeredChecks(1);
      try {
         const client = new AbortController();
         const reload = reloadUntil(env, client.signal);
         expect(await pollUntil(() => spy.mock.calls.length === 1)).toBe(true);
         client.abort(new Error("the client went away"));
         expect(await reload).toBeInstanceOf(Error);
         release();
         expect(
            await pollUntil(() => loaded.refusedInputCount() === 1, 5_000),
         ).toBe(true);
         expect(loaded.inputCheckUnfinished()).toBe(false);
      } finally {
         release();
         spy.mockRestore();
      }
   }, 30_000);

   it("still answers the others who share it", async () => {
      await published();
      const env = await server();
      const { spy, release } = brokeredChecks(0);
      try {
         await load(env);
         expect(await pollUntil(() => spy.mock.calls.length === 1)).toBe(true);
         table(COLUMN_GONE);
         const client = new AbortController();
         const reload = reloadUntil(env, client.signal);
         const other = env.recheckVersion(PKG, V, "route");
         client.abort(new Error("the client went away"));
         expect(await reload).toBeInstanceOf(Error);
         release();
         const answered = await other;
         expect(answered.inputCheckUnfinished()).toBe(false);
         expect(answered.refusedInputCount()).toBe(1);
      } finally {
         release();
         spy.mockRestore();
      }
   });

   it("refuses those who wait for it when the environment closes", async () => {
      await published();
      const env = await server();
      const { spy, release } = brokeredChecks(0);
      try {
         await load(env);
         expect(await pollUntil(() => spy.mock.calls.length === 1)).toBe(true);
         const waiting = [
            env.recheckVersion(PKG, V, "reload"),
            env.recheckVersion(PKG, V, "route"),
         ].map((check) => check.catch((error: unknown) => error));
         const closed = env.closeAllConnections();
         release();
         await closed;
         for (const error of await Promise.all(waiting)) {
            expect(error).toBeInstanceOf(EnvironmentNotFoundError);
         }
         expect(spy.mock.calls.length).toBe(1);
      } finally {
         release();
         spy.mockRestore();
      }
   });
});

describe("a loaded version", () => {
   it("is checked after an edit of a connection it reads, and not of another", async () => {
      await published();
      const env = await server();
      const loaded = await load(env);
      await inputChecksSettled(env, PKG, V);
      table(COLUMN_GONE);
      const edited = (name: string) =>
         (
            env as unknown as {
               refreshBuildPlans(changed: ReadonlySet<string>): void;
            }
         ).refreshBuildPlans(new Set([name]));
      edited("elsewhere");
      await inputChecksSettled(env, PKG, V);
      expect(loaded.refusedInputCount()).toBe(0);
      edited("duckdb");
      await inputChecksSettled(env, PKG, V);
      expect(loaded.refusedInputCount()).toBe(1);
   });

   it("holds no shared place for its own duckdb", async () => {
      await published();
      const env = await server();
      const { inputCheckQueue } = env as unknown as {
         inputCheckQueue: InputCheckQueue;
      };
      const add = spyOn(inputCheckQueue, "add");
      const loaded = await load(env);
      await inputChecksSettled(env, PKG, V);
      expect([...loaded.checkedConnections()]).toEqual(["duckdb"]);
      expect([...add.mock.calls[0][1].connections()]).toEqual([]);
   });

   it("is checked again when a connection changes under a running check", async () => {
      await published();
      const env = await server();
      const { spy, release } = heldChecks();
      try {
         const loaded = await load(env);
         expect(await pollUntil(() => spy.mock.calls.length === 1)).toBe(true);
         (
            env as unknown as {
               refreshBuildPlans(changed: ReadonlySet<string>): void;
            }
         ).refreshBuildPlans(new Set(["duckdb"]));
         table(COLUMN_GONE);
         release();
         await inputChecksSettled(env, PKG, V);
         expect(spy.mock.calls.length).toBe(2);
         expect(loaded.refusedInputCount()).toBe(1);
      } finally {
         release();
         spy.mockRestore();
      }
   });

   it("answers a reload and a re-check that came during a check from one check started after them", async () => {
      await published();
      const env = await server();
      const original = bindingCheck.runBindingCheck;
      const { promise: held, resolve: release } = Promise.withResolvers<void>();
      let read = false;
      const spy = spyOn(bindingCheck, "runBindingCheck").mockImplementationOnce(
         async (job) => {
            const found = await original(job);
            read = true;
            await held;
            return found;
         },
      );
      try {
         await load(env);
         expect(await pollUntil(() => read)).toBe(true);
         table(COLUMN_GONE);
         const asked = [
            env.recheckVersion(PKG, V, "reload"),
            env.recheckVersion(PKG, V, "route"),
         ];
         release();
         for (const answered of await Promise.all(asked)) {
            expect(answered.refusedInputCount()).toBe(1);
         }
         expect(spy.mock.calls.length).toBe(2);
      } finally {
         release();
         spy.mockRestore();
      }
   });

   it("is loaded again for a reload that waited on a background check, when only a load settles it", async () => {
      await published();
      const env = await server();
      const { spy, release } = heldChecks();
      try {
         const loaded = await load(env);
         expect(await pollUntil(() => spy.mock.calls.length === 1)).toBe(true);
         spyOn(loaded, "checkNeedsLoad").mockReturnValue(true);
         const reloaded = env.recheckVersion(PKG, V, "reload");
         release();
         expect(await reloaded).not.toBe(loaded);
         expect(env.getVersionService()!.cache.peek(PKG, V)).toBe(
            await reloaded,
         );
         await inputChecksSettled(env, PKG, V);
      } finally {
         release();
         spy.mockRestore();
      }
   });

   it("is loaded again for a reload that waits beside a run, when only a load settles it", async () => {
      await published();
      const env = await server();
      const { spy, release } = heldChecks();
      try {
         const loaded = await load(env);
         expect(await pollUntil(() => spy.mock.calls.length === 1)).toBe(true);
         spyOn(loaded, "checkNeedsLoad").mockReturnValue(true);
         const forRun = env.checkInputsForRun(loaded);
         const reloaded = env.recheckVersion(PKG, V, "reload");
         release();
         expect(await reloaded).not.toBe(loaded);
         expect(await forRun).toBe(await reloaded);
         await inputChecksSettled(env, PKG, V);
         // A run alone checks the copy served, and loads nothing.
         const now = await reloaded;
         spyOn(now, "checkNeedsLoad").mockReturnValue(true);
         expect(await env.checkInputsForRun(now)).toBe(now);
      } finally {
         release();
         spy.mockRestore();
      }
   });

   it("is loaded again by a re-check while a model file is refused, and serves the file once it compiles", async () => {
      await published();
      const file = path.join(envPath, PKG, V, "model.malloy");
      const compiles = fs.readFileSync(file, "utf8");
      fs.writeFileSync(file, "source: t is nowhere\n");
      const env = await server();
      const first = await load(env);
      await inputChecksSettled(env, PKG, V);
      expect(first.getInputContract()).toBeDefined();
      expect([...first.refusedModelPaths()]).toEqual(["model.malloy"]);

      const checked = await env.recheckVersion(PKG, V, "route");
      expect(checked).not.toBe(first);
      expect([...checked.refusedModelPaths()]).toEqual(["model.malloy"]);

      fs.writeFileSync(file, compiles);
      const reloaded = await env.recheckVersion(PKG, V, "reload");
      expect(reloaded).not.toBe(checked);
      expect([...reloaded.refusedModelPaths()]).toEqual([]);
      expect(reloaded.getInputContract()).toBeDefined();
      await inputChecksSettled(env, PKG, V);
      // Nothing is refused now, so the same copy is checked where it is.
      expect(await env.recheckVersion(PKG, V, "reload")).toBe(reloaded);
   });

   it("is checked by a reload, which answers after the check, compiles nothing and takes no new column", async () => {
      await published();
      const env = await server();
      const loaded = await load(env);
      await inputChecksSettled(env, PKG, V);
      const environments = {
         publisherConfigIsFrozen: false,
         getEnvironment: async () => env,
      } as unknown as EnvironmentStore;
      const controller = new PackageController(
         environments,
         testRetrieval(environments),
      );
      const reload = () =>
         controller.reloadPackage("testEnv", PKG, "rest", VersionRef.parse(V));
      const compiles = spyOn(getPackageLoadPool(), "loadPackage");
      try {
         table("id,label,extra,added\n1,a,x,y\n");
         expect((await reload()).mode).toBe("unchanged");
         expect(loaded.refusedInputCount()).toBe(0);
         const t = loaded.getModel("model.malloy")?.getModelDef()?.contents
            .t as { fields: { name: string }[] } | undefined;
         expect(t?.fields.map((f) => f.name)).toEqual(["id", "label", "extra"]);
         table(COLUMN_GONE);
         expect((await reload()).mode).toBe("unchanged");
         expect(loaded.refusedInputCount()).toBe(1);
         expect(compiles).not.toHaveBeenCalled();
         expect(env.getVersionService()!.cache.peek(PKG, V)).toBe(loaded);
      } finally {
         compiles.mockRestore();
      }
   });
});
