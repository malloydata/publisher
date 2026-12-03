// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A fatal DuckDB error kills the shared instance and closes its wrappers
// (duckdb_hard_close.ts); the Publisher cache must then answer the next lookup
// with a fresh wrapper rather than the dead one.
import { DuckDBConnection as NativeConnection } from "@duckdb/node-api";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { MalloyConfig, MalloyError, Runtime } from "@malloydata/malloy";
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
import * as os from "os";
import * as path from "path";
import { resetLivenessStateForTests } from "../test_helpers/liveness_state";
import { logger } from "../logger";
import {
   ConnectionSetupCrashedError,
   DUCKDB_DRAIN_OVERDUE_MESSAGE,
   DuckDBInstanceReplacingError,
   DuckDBInstanceUnrecoverableError,
   DuckDBQueryCrashedError,
   duckDBRefusalOfMessage,
   StoreUnrecoverableError,
   DuckLakeCatalogUnavailableError,
   errorReason,
   internalErrorToHttpError,
   ServiceUnavailableError,
} from "../errors";
import {
   INTERNAL_ERROR,
   INVALIDATED_ERROR,
   failLikeDuckDB,
   invalidateInstanceOf,
   kill,
   killBySibling,
   onNativeConnect,
} from "../test_helpers/duckdb_fatal_fake";
import { holdDownConnection } from "../test_helpers/held_down_connection";
import { rawSQL } from "../test_helpers/ducklake_fake";
import { startMetricsHarness } from "../test_helpers/metrics_harness";
import { resetInstrumentsForTesting } from "../telemetry";
import { installSettings } from "../test_helpers/settings_env";
import { buildEnvironmentMalloyConfig } from "./connection";
import { isDuckLakeCatalogUnavailable } from "./ducklake_catalog_unavailable";
import * as hardClose from "./duckdb_hard_close";
import * as lockdown from "./duckdb_lockdown";
import {
   abandonedDuckDBInstanceCount,
   deadInstanceClosed,
   isInvalidatedDuckDBConnection,
   resetDuckDBDeathForTests,
} from "./duckdb_hard_close";
import * as sharing from "./duckdb_instance_sharing";
import {
   type DuckDBIsolationScope,
   setDuckDBLockedReopenWaitMsForTesting,
   withDuckDBIsolationScope,
   heldDownConnections,
   resetHeldDownConnectionsForTests,
} from "./duckdb_instance_sharing";
import * as sessionSetup from "./duckdb_session_setup";
import { classifyBuildError } from "./materialization/run/build_failure_class";
import { Package } from "./package";
import { mapRunError } from "./query_execution";

type Handle = { run(sql: string): Promise<unknown>; disconnectSync(): void };
const handleOf = (connection: DuckDBConnection) =>
   (connection as unknown as { connection: Handle }).connection;
const activeDBOf = (connection: DuckDBConnection) =>
   DuckDBConnection.activeDBs[
      (connection as unknown as { shareKey: string }).shareKey
   ];

/** Intercepts only `root`'s connections: a lookup another spec left running reaches the step too. */
function interceptSessionSetup(
   root: string,
   step: (connection: DuckDBConnection) => Promise<void>,
   { once = false } = {},
) {
   const real = sessionSetup.applyExtensionSessionSettings;
   const calls: DuckDBConnection[] = [];
   const spy = spyOn(
      sessionSetup,
      "applyExtensionSessionSettings",
   ).mockImplementation(async (connection, options) => {
      const { normalized } = connection as unknown as {
         normalized: { workingDirectory?: string };
      };
      if (normalized.workingDirectory !== root)
         return real(connection, options);
      calls.push(connection);
      return once && calls.length > 1
         ? real(connection, options)
         : step(connection);
   });
   return { calls, restore: () => spy.mockRestore() };
}

/** What the query route answers for `error` raised while a query runs. */
function answerOf(error: unknown) {
   let mapped: unknown;
   try {
      mapRunError(error, {
         packageName: "p",
         modelPath: "m.malloy",
         failurePrefix: "Query execution failed",
         passThrough: [],
         logFailure: () => {},
      });
   } catch (thrown) {
      mapped = thrown;
   }
   return internalErrorToHttpError(mapped as Error, { log: false });
}

describe("the status a query answers for a DuckDB instance's death", () => {
   it("is a 400 for the fatal statement itself, and a 503 with a server-authored message for every later refusal, with Retry-After only where something clears it", () => {
      expect(answerOf(new Error(INTERNAL_ERROR)).status).toBe(400);
      for (const [error, reason, headers] of [
         [
            new DuckDBInstanceReplacingError(),
            "CONNECTION_REPLACING",
            { "Retry-After": "5" },
         ],
         [
            new DuckLakeCatalogUnavailableError("lake"),
            "CONNECTION_REPLACING",
            { "Retry-After": "5" },
         ],
         // Nothing clears it under the default liveness probe, so no hint.
         [
            new DuckDBInstanceUnrecoverableError(),
            "CONNECTION_UNRECOVERABLE",
            {},
         ],
         // The store's loss restarts the pod, which clears it.
         [
            new StoreUnrecoverableError(),
            "STORE_UNRECOVERABLE",
            { "Retry-After": "30" },
         ],
      ] as const) {
         const answer = answerOf(error);
         // A 503, so a router reruns the query on another replica: the fault is this pod's and the query never ran.
         expect(answer.status).toBe(503);
         expect(answer.headers ?? {}).toEqual(headers);
         expect(answer.json.message).toBe(error.message);
         // A client tells "retry" from "needs a restart" by this, not by the message.
         expect(answer.json.reason).toBe(reason);
         expect(errorReason(error)).toBe(reason);
      }
      expect(answerOf(new DuckDBInstanceReplacingError()).json.message).toMatch(
         /temporarily unavailable.*Retry shortly/,
      );
      expect(
         answerOf(new DuckDBInstanceUnrecoverableError()).json.message,
      ).toMatch(/server restart/);
   });

   it("keeps the 503 of any refusal that says to retry, on every run path, never a 400", () => {
      expect(
         answerOf(new ServiceUnavailableError("Memory limit reached")).status,
      ).toBe(503);
   });

   it("is transient in this process for an instance being replaced only, by its type", () => {
      expect(new DuckDBInstanceReplacingError()).toBeInstanceOf(
         ServiceUnavailableError,
      );
      expect(new DuckDBInstanceUnrecoverableError()).not.toBeInstanceOf(
         ServiceUnavailableError,
      );
   });

   it("is transient in this process for a lost DuckLake catalog too, by its type", () => {
      expect(new DuckLakeCatalogUnavailableError("lake")).toBeInstanceOf(
         ServiceUnavailableError,
      );
   });

   it("keeps a lost DuckLake catalog's code, message and build classification, which its readers key on", () => {
      const lost = new DuckLakeCatalogUnavailableError("lake");
      expect(lost.code).toBe("ducklake_catalog_unavailable");
      expect(lost.kind).toBe("ducklake_catalog_unavailable");
      expect(lost.message).toBe(
         'DuckLake catalog "lake" is not attached on its DuckDB instance; the connection is reopened on the next lookup',
      );
      // Unclassified, as it was before it became a ServiceUnavailableError.
      expect(classifyBuildError(lost)).toBeUndefined();
      expect(isDuckLakeCatalogUnavailable(lost)).toBe(true);
      expect(
         isDuckLakeCatalogUnavailable({
            problems: [
               { code: "failed-to-fetch-table-schema", message: lost.message },
            ],
         }),
      ).toBe(true);
      expect(
         isDuckLakeCatalogUnavailable({
            problems: [
               {
                  code: "failed-to-fetch-table-schema",
                  message: `Catalog Error: Table "${lost.message}" does not exist`,
               },
            ],
         }),
      ).toBe(false);
   });

   it("is read as a retryable build failure, by the words of its message", () => {
      expect(classifyBuildError(new DuckDBInstanceReplacingError())).toBe(true);
      expect(classifyBuildError(new DuckDBInstanceUnrecoverableError())).toBe(
         true,
      );
   });
});

/**
 * A second wrapper on `connection`'s instance with a statement in flight,
 * which keeps the instance draining once it dies. `release` settles it.
 */
async function holdInstance(
   connection: DuckDBConnection,
   scope: DuckDBIsolationScope,
) {
   // In the connection's own scope: any other is refused its file.
   const sibling = withDuckDBIsolationScope(
      scope,
      () =>
         new DuckDBConnection({
            ...(connection as unknown as { normalized: object }).normalized,
         } as never),
   );
   await rawSQL(sibling, "SELECT 1");
   expect(activeDBOf(sibling)).toBe(activeDBOf(connection));
   let release!: () => void;
   const gate = new Promise<void>((resolve) => (release = resolve));
   let entered!: () => void;
   const started = new Promise<void>((resolve) => (entered = resolve));
   handleOf(sibling).run = async () => {
      entered();
      await gate;
      throw new Error(INVALIDATED_ERROR);
   };
   const pending = rawSQL(sibling, "SELECT 'held'").catch(() => {});
   await started;
   return async () => {
      release();
      await pending;
      await sibling.close();
   };
}

describe("an environment's DuckDB connection whose instance died", () => {
   let envPath: string;
   let restoreSettings: () => void;
   const releases: Array<() => Promise<void>> = [];

   beforeEach(() => {
      restoreSettings = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }).restore;
      envPath = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "duckdb-eviction-")),
      );
   });

   afterEach(async () => {
      for (const release of releases.splice(0)) await release();
      resetDuckDBDeathForTests();
      resetLivenessStateForTests();
      setDuckDBLockedReopenWaitMsForTesting(undefined);
      restoreSettings();
      fs.rmSync(envPath, { recursive: true, force: true });
   });

   function environment(onDuckDBReopened?: (name: string) => void) {
      const env = buildEnvironmentMalloyConfig(
         [
            {
               name: "plain",
               type: "duckdb",
               duckdbConnection: { setupSQL: "SELECT 1" },
            },
         ],
         envPath,
         false,
         { onDuckDBReopened },
      );
      releases.push(() => env.releaseConnections().catch(() => {}));
      return env;
   }
   const lookup = (env: ReturnType<typeof environment>, name = "plain") =>
      env.malloyConfig.connections.lookupConnection(
         name,
      ) as Promise<DuckDBConnection>;

   /** The connection, opened: a lookup alone issues no statement for a plain one. */
   async function opened(env: ReturnType<typeof environment>, name = "plain") {
      const connection = await lookup(env, name);
      await connection.runSQL("SELECT 1");
      return connection;
   }

   it("is replaced by a lookup with a fresh connection", async () => {
      const env = environment();
      const first = await opened(env);
      await kill(first);
      expect(isInvalidatedDuckDBConnection(first)).toBe(true);

      const fresh = await lookup(env);

      expect(fresh).not.toBe(first);
      expect(isInvalidatedDuckDBConnection(fresh)).toBe(false);
      expect((await fresh.runSQL("SELECT 1 AS one")).rows).toEqual([
         { one: 1 },
      ]);
      expect(await lookup(env)).toBe(fresh);
      // The nameless lookup answers with the same replacement.
      expect(await env.malloyConfig.connections.lookupConnection()).toBe(fresh);
   });

   it("counts the death and the replacement once each", async () => {
      const harness = await startMetricsHarness();
      resetInstrumentsForTesting();
      try {
         const env = environment();
         const first = await opened(env);
         await kill(first);
         await lookup(env);

         expect(
            await harness.collectCounter(
               "publisher_duckdb_instance_deaths_total",
            ),
         ).toBe(1);
         expect(
            await harness.collectCounter(
               "publisher_duckdb_instance_replacements_total",
            ),
         ).toBe(1);
         // A recovered instance is closed, not abandoned.
         expect(
            await harness.collectCounter(
               "publisher_duckdb_instance_abandons_total",
            ),
         ).toBe(0);
      } finally {
         await harness.shutdown();
         resetInstrumentsForTesting();
      }
   });

   it("names the instance in the death log and the eviction log alike", async () => {
      const error = spyOn(logger, "error").mockImplementation(() => logger);
      const info = spyOn(logger, "info").mockImplementation(() => logger);
      try {
         const env = environment();
         const first = await opened(env);
         await kill(first);
         await lookup(env);

         const death = (error.mock.calls as unknown[][]).find(
            ([, fields]) =>
               (fields as { code?: string })?.code ===
               "duckdb_instance_invalidated",
         )?.[1] as { instance?: number; fatalType: string };
         const eviction = (info.mock.calls as unknown[][]).find(([message]) =>
            String(message).startsWith("Replacing a DuckDB connection"),
         )?.[1] as { instance?: number };
         expect(death.fatalType).toBe("INTERNAL");
         expect(typeof death.instance).toBe("number");
         expect(death.instance).toBe(eviction.instance);
      } finally {
         error.mockRestore();
         info.mockRestore();
      }
   });

   it("is replaced by a lookup with a fresh connection: motherduck", async () => {
      const env = buildEnvironmentMalloyConfig(
         [
            {
               name: "md",
               type: "motherduck",
               motherduckConnection: { accessToken: "md-token" },
            },
         ],
         envPath,
         false,
         {},
      );
      releases.push(() => env.releaseConnections().catch(() => {}));
      // No MotherDuck account: the wrapper opens a local database instead, and the catalog read its lock ends with is skipped.
      const proto = DuckDBConnection.prototype as unknown as {
         init(this: object): Promise<void>;
      };
      const init = proto.init;
      proto.init = function (this: object) {
         const wrapper = this as {
            isMotherDuck: boolean;
            normalized: { databasePath: string; motherDuckToken?: string };
         };
         wrapper.isMotherDuck = false;
         wrapper.normalized.databasePath = ":memory:";
         wrapper.normalized.motherDuckToken = undefined;
         return init.call(this);
      };
      const locked = spyOn(lockdown, "lockDownDuckDBSession").mockResolvedValue(
         undefined,
      );
      try {
         const first = await opened(env, "md");
         await kill(first);

         const fresh = await lookup(env, "md");

         expect(fresh).not.toBe(first);
         expect(isInvalidatedDuckDBConnection(fresh)).toBe(false);
         expect((await fresh.runSQL("SELECT 1 AS one")).rows).toEqual([
            { one: 1 },
         ]);
      } finally {
         locked.mockRestore();
         proto.init = init;
      }
   });

   it("is replaced once for concurrent lookups, and its death is reported once", async () => {
      const reopened: string[] = [];
      const env = environment((name) => reopened.push(name));
      const first = await opened(env);
      await kill(first);

      const fresh = await Promise.all([
         lookup(env),
         lookup(env),
         lookup(env),
         lookup(env),
      ]);

      expect(fresh[0]).not.toBe(first);
      for (const connection of fresh) expect(connection).toBe(fresh[0]);
      await lookup(env);
      expect(reopened).toEqual(["plain"]);
   });

   it("is disowned, so the environment's release never touches it again", async () => {
      const env = environment();
      const first = await opened(env);
      await kill(first);
      const hardClosed = spyOn(hardClose, "hardCloseWhenIdle");
      try {
         const fresh = await lookup(env);
         const evictedClosed = () =>
            hardClosed.mock.calls.filter(([c]) => c === first).length;
         expect(evictedClosed()).toBe(1);

         await env.releaseConnections();

         expect(evictedClosed()).toBe(1);
         expect(hardClosed.mock.calls.some(([c]) => c === fresh)).toBe(true);
      } finally {
         hardClosed.mockRestore();
      }
   });

   it("closes the wrapper a lookup rebuilds after a release took its snapshot, so none outlives the generation", async () => {
      const owned = spyOn(hardClose, "ownDuckDBConnection");
      try {
         const env = environment();
         const first = await opened(env);
         await kill(first);
         // The eviction's close, held until the release has taken its snapshot.
         let open!: () => void;
         const gate = new Promise<void>((resolve) => (open = resolve));
         const close = first.close.bind(first);
         first.close = () => gate.then(close);
         const settle = () => new Promise<void>((r) => setImmediate(r));
         // This lookup evicts `first` and waits on its close, then rebuilds.
         const waiting = lookup(env).catch((error: unknown) => error);
         await settle();
         const released = env.releaseConnections();
         await settle();
         open();
         await Promise.all([released, waiting]);

         const rebuilt = owned.mock.calls
            .map(([, connection]) => connection as DuckDBConnection)
            .filter((connection) => connection !== first);
         expect(rebuilt).toHaveLength(1);
         expect(hardClose.isDuckDBConnectionClosed(rebuilt[0])).toBe(true);
      } finally {
         owned.mockRestore();
      }
   });

   it("is replaced once when it dies in its session-settings step, which swallows a death another statement caused, and the lookup succeeds on the second attempt", async () => {
      const env = environment();
      const setup = interceptSessionSetup(
         envPath,
         async (wrapper) => {
            await rawSQL(wrapper, "SELECT 1");
            invalidateInstanceOf(handleOf(wrapper));
            // The invalidated answer, not a killer's text: the step did not cause the death.
            handleOf(wrapper).run = () =>
               Promise.reject(new Error(INVALIDATED_ERROR));
            await rawSQL(wrapper, "SELECT 2").catch(() => {});
         },
         { once: true },
      );
      try {
         const fresh = await lookup(env);

         expect(setup.calls).toHaveLength(2);
         expect(fresh).toBe(setup.calls[1]);
         expect(isInvalidatedDuckDBConnection(setup.calls[0])).toBe(true);
         expect((await fresh.runSQL("SELECT 1 AS one")).rows).toEqual([
            { one: 1 },
         ]);
         expect(heldDownConnections()).toEqual([]);
      } finally {
         setup.restore();
      }
   });

   it("latches a connection whose session-settings step swallows the killer: the request answers 424 CONNECTION_SETUP_CRASHED, nothing lists it, and no later request builds an instance", async () => {
      const env = environment();
      const deaths: unknown[] = [];
      const unsubscribe = hardClose.onDuckDBInstanceDead((dead) =>
         deaths.push(dead),
      );
      const setup = interceptSessionSetup(envPath, async (wrapper) => {
         await rawSQL(wrapper, "SELECT 1");
         invalidateInstanceOf(handleOf(wrapper));
         handleOf(wrapper).run = () =>
            Promise.reject(new Error(INTERNAL_ERROR));
         await rawSQL(wrapper, "SELECT 2").catch(() => {});
      });
      try {
         const first = await lookup(env).catch((error: unknown) => error);

         expect(first).toBeInstanceOf(ConnectionSetupCrashedError);
         const answer = answerOf(first);
         expect(answer.status).toBe(424);
         expect(answer.json.reason).toBe("CONNECTION_SETUP_CRASHED");
         expect(answer.json.message).not.toContain(INTERNAL_ERROR);
         // A restart reruns the crash, so no list a restart is the cure for carries it.
         expect(heldDownConnections()).toEqual([]);

         // Every later lookup is refused before a wrapper is built.
         for (let i = 0; i < 2; i++) {
            await expect(lookup(env)).rejects.toBeInstanceOf(
               ConnectionSetupCrashedError,
            );
         }
         expect(setup.calls).toHaveLength(1);
         expect(deaths).toHaveLength(1);
      } finally {
         setup.restore();
         unsubscribe();
      }
   });

   it("builds one instance for concurrent lookups whose setup crashes it, and answers every one 424", async () => {
      const env = environment();
      const deaths: unknown[] = [];
      const unsubscribe = hardClose.onDuckDBInstanceDead((dead) =>
         deaths.push(dead),
      );
      const setup = interceptSessionSetup(envPath, async (wrapper) => {
         await rawSQL(wrapper, "SELECT 1");
         invalidateInstanceOf(handleOf(wrapper));
         handleOf(wrapper).run = () =>
            Promise.reject(new Error(INTERNAL_ERROR));
         await rawSQL(wrapper, "SELECT 2");
      });
      try {
         const settled = await Promise.allSettled(
            [1, 2, 3].map(() => lookup(env)),
         );

         for (const outcome of settled) {
            expect(outcome.status).toBe("rejected");
            expect((outcome as PromiseRejectedResult).reason).toBeInstanceOf(
               ConnectionSetupCrashedError,
            );
         }
         // Each lookup ran its step on the one wrapper; none built a second instance to crash.
         expect(new Set(setup.calls).size).toBe(1);
         expect(deaths).toHaveLength(1);
      } finally {
         setup.restore();
         unsubscribe();
      }
   });

   it("latches a setup crash the moment its statement kills the instance: a lookup that arrives before the crashing step settles builds no second instance", async () => {
      const env = environment();
      let release!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      let killed!: () => void;
      const crashed = new Promise<void>((resolve) => (killed = resolve));
      const setup = interceptSessionSetup(envPath, async (wrapper) => {
         await rawSQL(wrapper, "SELECT 1");
         invalidateInstanceOf(handleOf(wrapper));
         handleOf(wrapper).run = () =>
            Promise.reject(new Error(INTERNAL_ERROR));
         await rawSQL(wrapper, "SELECT 2").catch(() => {});
         killed();
         // The step outlives its crash, as one that goes on to clean up does.
         await gate;
      });
      try {
         const first = lookup(env).catch((error: unknown) => error);
         await crashed;

         await expect(lookup(env)).rejects.toBeInstanceOf(
            ConnectionSetupCrashedError,
         );
         expect(setup.calls).toHaveLength(1);

         release();
         expect(await first).toBeInstanceOf(ConnectionSetupCrashedError);
         expect(setup.calls).toHaveLength(1);
      } finally {
         release();
         setup.restore();
      }
   });

   it("latches a setup crash whose probe a sibling's invalidated answer outruns: 424, not listed, no hold-down line", async () => {
      const env = environment();
      let wrapper: DuckDBConnection | undefined;
      let kick!: () => void;
      const kicked = new Promise<void>((resolve) => (kick = resolve));
      // The sibling's statement fails with the invalidated text while the killer's probe is still connecting.
      const sibling = kicked.then(() =>
         rawSQL(wrapper!, "SELECT 3").catch(() => {}),
      );
      const error = spyOn(logger, "error").mockImplementation(() => logger);
      const setup = interceptSessionSetup(envPath, async (current) => {
         wrapper = current;
         await rawSQL(current, "ATTACH ':memory:' AS x");
         const handle = handleOf(current);
         invalidateInstanceOf(handle);
         onNativeConnect(activeDBOf(current).instance, async (connect) => {
            kick();
            await sibling;
            return connect();
         });
         let calls = 0;
         handle.run = () =>
            Promise.reject(
               new Error(calls++ === 0 ? INTERNAL_ERROR : INVALIDATED_ERROR),
            );
         await rawSQL(current, "SELECT 2").catch(() => {});
      });
      try {
         const first = await lookup(env).catch((thrown: unknown) => thrown);

         expect(first).toBeInstanceOf(ConnectionSetupCrashedError);
         expect(heldDownConnections()).toEqual([]);
         expect(
            (error.mock.calls as unknown[][]).map(
               ([, meta]) => (meta as { code?: string } | undefined)?.code,
            ),
         ).not.toContain("duckdb_connection_unrecoverable");
      } finally {
         setup.restore();
         error.mockRestore();
      }
   });

   it("latches nothing for a killer that reaches the setup step late on an instance a different statement already killed: the hold-down stands", async () => {
      const env = environment();
      let wrapper: DuckDBConnection | undefined;
      let entered!: () => void;
      const inFlight = new Promise<void>((resolve) => (entered = resolve));
      let releaseStep!: () => void;
      const held = new Promise<void>((resolve) => (releaseStep = resolve));
      const setup = interceptSessionSetup(
         envPath,
         async (current) => {
            wrapper = current;
            await rawSQL(current, "ATTACH ':memory:' AS x");
            // The step's own statement is in flight when another statement kills the instance, and fails with a killer's text afterwards.
            handleOf(current).run = async () => {
               entered();
               await held;
               throw new Error(INTERNAL_ERROR);
            };
            await rawSQL(current, "SELECT 2");
         },
         { once: true },
      );
      const error = spyOn(logger, "error").mockImplementation(() => logger);
      try {
         const first = lookup(env).catch((thrown: unknown) => thrown);
         await inFlight;
         const sibling = withDuckDBIsolationScope(
            { owner: "environment", root: envPath, kind: "duckdb" },
            () =>
               new DuckDBConnection({
                  ...(wrapper as unknown as { normalized: object }).normalized,
               } as never),
         );
         await rawSQL(sibling, "SELECT 1");
         handleOf(sibling).run = () =>
            Promise.reject(new Error(INVALIDATED_ERROR));
         await rawSQL(sibling, "SELECT 3").catch(() => {});
         releaseStep();

         expect(await first).not.toBeInstanceOf(ConnectionSetupCrashedError);
         expect(heldDownConnections()).toHaveLength(1);
         await expect(lookup(env)).rejects.toBeInstanceOf(
            DuckDBInstanceUnrecoverableError,
         );
         await sibling.close();
      } finally {
         setup.restore();
         error.mockRestore();
      }
   });

   it("latches a setup crash whose killer probes second, behind a query's killer whose probe answers first", async () => {
      const env = environment();
      let wrapper: DuckDBConnection | undefined;
      let entered!: () => void;
      const inFlight = new Promise<void>((resolve) => (entered = resolve));
      let releaseStep!: () => void;
      const held = new Promise<void>((resolve) => (releaseStep = resolve));
      const gates = [0, 1].map(() => {
         let open!: () => void;
         const gate = new Promise<void>((resolve) => (open = resolve));
         let started!: () => void;
         const probing = new Promise<void>((resolve) => (started = resolve));
         return { gate, open, probing, started };
      });
      const setup = interceptSessionSetup(
         envPath,
         async (current) => {
            wrapper = current;
            await rawSQL(current, "ATTACH ':memory:' AS x");
            handleOf(current).run = async () => {
               entered();
               await held;
               throw new Error(INTERNAL_ERROR);
            };
            await rawSQL(current, "SELECT 2");
         },
         { once: true },
      );
      const error = spyOn(logger, "error").mockImplementation(() => logger);
      try {
         const first = lookup(env).catch((thrown: unknown) => thrown);
         await inFlight;
         const sibling = withDuckDBIsolationScope(
            { owner: "environment", root: envPath, kind: "duckdb" },
            () =>
               new DuckDBConnection({
                  ...(wrapper as unknown as { normalized: object }).normalized,
               } as never),
         );
         await rawSQL(sibling, "SELECT 1");
         invalidateInstanceOf(handleOf(sibling));
         let probes = 0;
         // Each killer's probe waits at its own gate: the query's is first in, the setup step's second.
         onNativeConnect(activeDBOf(wrapper!).instance, async (connect) => {
            const mine = gates[probes++];
            mine.started();
            await mine.gate;
            return connect();
         });
         handleOf(sibling).run = () =>
            Promise.reject(new Error(INTERNAL_ERROR));
         const query = rawSQL(sibling, "SELECT 3").catch((e: unknown) => e);
         await gates[0].probing;
         releaseStep();
         await gates[1].probing;
         // The query's probe answers first and marks the death in the query's context.
         gates[0].open();
         await query;
         gates[1].open();

         expect(await first).toBeInstanceOf(ConnectionSetupCrashedError);
         expect(heldDownConnections()).toEqual([]);
         await sibling.close().catch(() => {});
      } finally {
         setup.restore();
         error.mockRestore();
      }
   });

   it("abandons the instance of a setup crash once, past the abandon cap too, and never lists the connection", async () => {
      const held: Array<{ release(): void }> = [];
      for (let i = 0; i < 4; i++) {
         held.push(
            await holdDownConnection(
               fs.mkdtempSync(path.join(envPath, "held-")),
               `held${i}`,
            ),
         );
      }
      // Those four are listed as down for their files; this test is about the one after them.
      resetHeldDownConnectionsForTests();
      const env = environment();
      const abandonedBefore = abandonedDuckDBInstanceCount();
      const setup = interceptSessionSetup(envPath, async (wrapper) => {
         // An attached catalog makes the dying instance one DuckDB never frees.
         await rawSQL(wrapper, "ATTACH ':memory:' AS x");
         invalidateInstanceOf(handleOf(wrapper));
         handleOf(wrapper).run = () =>
            Promise.reject(new Error(INTERNAL_ERROR));
         await rawSQL(wrapper, "SELECT 2").catch(() => {});
      });
      try {
         expect(abandonedBefore).toBe(4);
         for (let i = 0; i < 3; i++) {
            await expect(lookup(env)).rejects.toBeInstanceOf(
               ConnectionSetupCrashedError,
            );
         }

         // Past the cap, and still one instance, which the latch keeps from being rebuilt per request.
         expect(abandonedDuckDBInstanceCount() - abandonedBefore).toBe(1);
         expect(setup.calls).toHaveLength(1);
         expect(heldDownConnections()).toEqual([]);
      } finally {
         setup.restore();
         for (const { release } of held) release();
      }
   });

   it("is not served from a wrapper refused as draining once the dead instance has closed", async () => {
      const reopened: string[] = [];
      const env = environment((name) => reopened.push(name));
      const first = await opened(env);
      const dead = activeDBOf(first);
      const release = await holdInstance(first, {
         owner: "environment",
         root: envPath,
         kind: "duckdb",
      });
      await kill(first);
      setDuckDBLockedReopenWaitMsForTesting(50);

      // The replacement opens the file while the dead instance still drains.
      const refused = await opened(env).catch((error: unknown) => error);
      expect(refused).toBeInstanceOf(DuckDBInstanceReplacingError);
      expect(answerOf(refused).status).toBe(503);
      expect(heldDownConnections()).toEqual([]);

      await release();
      expect(await deadInstanceClosed(dead)).toBe("closed");

      // The refused wrapper was evicted by its own lookup, so this one opens fresh.
      const healed = await opened(env);
      expect(isInvalidatedDuckDBConnection(healed)).toBe(false);
      expect((await healed.runSQL("SELECT 2 AS two")).rows).toEqual([
         { two: 2 },
      ]);
      // One death is reported once, not again for the refused wrapper.
      expect(reopened).toEqual(["plain"]);

      // The replacement's own death is a new instance, and is reported.
      await kill(healed);
      await lookup(env);
      expect(reopened).toEqual(["plain", "plain"]);
   });

   it("is freed once the dead instance that held it down for two windows closes: the cached wrapper is replaced, and nothing stays listed", async () => {
      const env = environment();
      const first = await opened(env);
      const dead = activeDBOf(first);
      const release = await holdInstance(first, {
         owner: "environment",
         root: envPath,
         kind: "duckdb",
      });
      await kill(first);
      setDuckDBLockedReopenWaitMsForTesting(50);

      // One window with no drain refuses as retryable; the next holds the connection down.
      await expect(opened(env)).rejects.toBeInstanceOf(
         DuckDBInstanceReplacingError,
      );
      const refused = await opened(env).catch((e: unknown) => e);
      expect(refused).toBeInstanceOf(DuckDBInstanceUnrecoverableError);
      // Its own words: a restart is not the only cure, and a table's read error quoting them reads back as the same refusal.
      expect((refused as Error).message).toBe(DUCKDB_DRAIN_OVERDUE_MESSAGE);
      expect(
         duckDBRefusalOfMessage(`Invalid SQL, ${DUCKDB_DRAIN_OVERDUE_MESSAGE}`)
            ?.message,
      ).toBe(DUCKDB_DRAIN_OVERDUE_MESSAGE);
      // The wrapper that carries the refusal is the one a later lookup finds cached.
      await expect(opened(env)).rejects.toBeInstanceOf(
         DuckDBInstanceUnrecoverableError,
      );
      expect(heldDownConnections()).toHaveLength(1);

      await release();
      expect(await deadInstanceClosed(dead)).toBe("closed");

      expect(heldDownConnections()).toEqual([]);
      const healed = await opened(env);
      expect(isInvalidatedDuckDBConnection(healed)).toBe(false);
      expect((await healed.runSQL("SELECT 2 AS two")).rows).toEqual([
         { two: 2 },
      ]);
      expect(heldDownConnections()).toEqual([]);
   });

   it("frees only its own hold when a drain ends: another file's instance held down under the same scope stays listed", async () => {
      const scope = {
         owner: "environment" as const,
         root: envPath,
         kind: "duckdb",
      };
      const env = environment();
      const first = await opened(env);
      const dead = activeDBOf(first);
      const release = await holdInstance(first, scope);
      await kill(first);
      setDuckDBLockedReopenWaitMsForTesting(50);
      await expect(opened(env)).rejects.toBeInstanceOf(
         DuckDBInstanceReplacingError,
      );
      await expect(opened(env)).rejects.toBeInstanceOf(
         DuckDBInstanceUnrecoverableError,
      );
      expect(heldDownConnections()).toHaveLength(1);

      // An edit moved the connection to another file, whose instance then died abandoned: only a restart frees it.
      const other = await holdDownConnection(
         fs.mkdtempSync(path.join(envPath, "other-")),
         "plain",
         scope,
      );
      try {
         expect(heldDownConnections()).toHaveLength(1);

         await release();
         expect(await deadInstanceClosed(dead)).toBe("closed");

         // The first file's drain ended; the second file's hold is not its to clear.
         expect(heldDownConnections()).toEqual([
            expect.objectContaining({ connection: "plain" }),
         ]);
      } finally {
         other.release();
      }
   });

   it("keeps a retired generation's wrapper refused after the drain that held it ends: only the current generation's refusal is freed", async () => {
      const env = environment();
      const first = await opened(env);
      const dead = activeDBOf(first);
      const release = await holdInstance(first, {
         owner: "environment",
         root: envPath,
         kind: "duckdb",
      });
      await kill(first);
      setDuckDBLockedReopenWaitMsForTesting(50);
      env.retire();

      await expect(opened(env)).rejects.toBeInstanceOf(
         DuckDBInstanceReplacingError,
      );
      await expect(opened(env)).rejects.toBeInstanceOf(
         DuckDBInstanceUnrecoverableError,
      );
      // A retired generation lists nothing.
      expect(heldDownConnections()).toEqual([]);

      await release();
      expect(await deadInstanceClosed(dead)).toBe("closed");

      await expect(opened(env)).rejects.toBeInstanceOf(
         DuckDBInstanceUnrecoverableError,
      );
   });

   it("answers a connection with attached databases the 503 CONNECTION_REPLACING while its file's dead instance drains, not a 400 attach failure", async () => {
      const first = await opened(environment());
      const dead = activeDBOf(first);
      const release = await holdInstance(first, {
         owner: "environment",
         root: envPath,
         kind: "duckdb",
      });
      await kill(first);
      setDuckDBLockedReopenWaitMsForTesting(50);
      // The same connection, edited to attach a database: it opens the file the dead instance still holds.
      const attaching = buildEnvironmentMalloyConfig(
         [
            {
               name: "plain",
               type: "duckdb",
               duckdbConnection: {
                  setupSQL: "SELECT 1",
                  attachedDatabases: [s3Attachment],
               },
            },
         ],
         envPath,
         false,
         {},
      );
      releases.push(() => attaching.releaseConnections().catch(() => {}));
      const error = spyOn(logger, "error").mockImplementation(() => logger);
      try {
         const refused = await lookup(attaching).catch((e: unknown) => e);

         expect(refused).toBeInstanceOf(DuckDBInstanceReplacingError);
         const answer = answerOf(refused);
         expect(answer.status).toBe(503);
         expect(answer.json.reason).toBe("CONNECTION_REPLACING");
         expect(answer.headers).toEqual({ "Retry-After": "5" });
         // A refusal is no attach failure.
         expect(
            (error.mock.calls as unknown[][]).map(([message]) => message),
         ).not.toContainEqual(expect.stringContaining("Failed to attach"));
      } finally {
         error.mockRestore();
         await release();
      }
      expect(await deadInstanceClosed(dead)).toBe("closed");
   });

   it("prepares a DuckDB connection the registry yields, so none leaves a lookup with its extensions unpinned and its session unlocked", async () => {
      const env = environment();
      const stub = new DuckDBConnection({
         name: "stub",
         databasePath: ":memory:",
         workingDirectory: envPath,
      } as never);
      releases.push(() => stub.close());
      const registry = (
         env.malloyConfig as unknown as {
            _managedLookup: {
               lookupConnection(name?: string): Promise<unknown>;
            };
         }
      )._managedLookup;
      const yielding = spyOn(registry, "lookupConnection").mockResolvedValue(
         stub,
      );
      const pinned = interceptSessionSetup(envPath, async () => {});
      const locked = spyOn(lockdown, "lockDownDuckDBSession");
      try {
         // A name no configured connection claims reaches the registry.
         const served =
            await env.malloyConfig.connections.lookupConnection("unclaimed");

         expect(served).toBe(stub);
         expect(pinned.calls).toEqual([stub]);
         expect(locked.mock.calls.map(([connection]) => connection)).toEqual([
            stub,
         ]);
      } finally {
         locked.mockRestore();
         pinned.restore();
         yielding.mockRestore();
      }
   });

   it("types the statement that killed its instance as a 400 of its own on the query path, with a fixed message, and logged by type only", async () => {
      const env = environment();
      const first = await opened(env);
      invalidateInstanceOf(handleOf(first));
      handleOf(first).run = () =>
         Promise.reject(
            new Error(`${INTERNAL_ERROR} reading s3://secret-bucket/t.parquet`),
         );
      const killer = (await rawSQL(first, "SELECT 2").catch(
         (error: unknown) => error,
      )) as Error;
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      const logFailure = mock(() => {});
      try {
         let mapped: unknown;
         try {
            mapRunError(killer, {
               packageName: "p",
               modelPath: "m.malloy",
               failurePrefix: "Query execution failed",
               passThrough: [],
               logFailure,
            });
         } catch (thrown) {
            mapped = thrown;
         }
         expect(mapped).toBeInstanceOf(DuckDBQueryCrashedError);
         expect((mapped as Error).cause).toBe(killer);
         const answer = internalErrorToHttpError(mapped as Error, {
            log: false,
         });
         expect(answer.status).toBe(400);
         expect(answer.json.reason).toBe("CONNECTION_CRASHED_BY_QUERY");
         // DuckDB's text can quote a value: neither the answer nor the log carries it.
         expect(answer.json.message).toBe(
            "Query execution failed: this request crashed the connection's database engine (a DuckDB INTERNAL error); do not resend it unchanged.",
         );
         expect(logFailure).not.toHaveBeenCalled();
         expect(warn.mock.calls as unknown[][]).toContainEqual([
            "A request crashed its connection's DuckDB instance",
            { packageName: "p", modelPath: "m.malloy", fatalType: "INTERNAL" },
         ]);

         // A step that wraps it keeps it as its cause, and is typed the same.
         expect(
            answerOf(
               new Error("Failed to attach database x", { cause: killer }),
            ).json.reason,
         ).toBe("CONNECTION_CRASHED_BY_QUERY");
         // An error that already has a class keeps it.
         expect(
            answerOf(new DuckDBInstanceReplacingError({ cause: killer }))
               .status,
         ).toBe(503);
         // The same text that killed nothing is the generic 400, as before.
         const unmarked = answerOf(new Error(INTERNAL_ERROR));
         expect(unmarked.status).toBe(400);
         expect(unmarked.json.reason).not.toBe("CONNECTION_CRASHED_BY_QUERY");
         // Off the query path it stays a generalized 500.
         const offPath = internalErrorToHttpError(killer, { log: false });
         expect(offPath.status).toBe(500);
         expect(offPath.json.message).not.toContain("INTERNAL");
      } finally {
         warn.mockRestore();
      }
   });

   for (const [form, source] of [
      ["sql", `plain.sql("SELECT 1 AS x")`],
      ["table", `plain.table("orders")`],
   ] as const) {
      it(`types a compile-time schema read of a ${form} source that killed its instance as the same fixed 400, quoting nothing`, async () => {
         const quoted = "secret-value-42";
         const serverPath = "/srv/secret-dir/duckdb_extension.cpp";
         const env = environment();
         const connection = await opened(env);
         failLikeDuckDB(
            handleOf(connection),
            `${INTERNAL_ERROR} reading '${quoted}' at ${serverPath}:42`,
         );
         const runtime = new Runtime({
            urlReader: { readURL: async () => "" },
            config: env.malloyConfig,
         });

         const failure = await runtime
            .loadQuery(`run: ${source} -> { select: * }`)
            .getSQL()
            .then(
               () => undefined,
               (error: unknown) => error,
            );

         expect(failure).toBeInstanceOf(MalloyError);
         expect(hardClose.isInvalidatedDuckDBConnection(connection)).toBe(true);
         const answer = answerOf(failure);
         expect(answer.status).toBe(400);
         expect(answer.json.reason).toBe("CONNECTION_CRASHED_BY_QUERY");
         expect(answer.json.message).toBe(
            "Query execution failed: this request crashed the connection's database engine (a DuckDB INTERNAL error); do not resend it unchanged.",
         );
         expect(JSON.stringify(answer)).not.toContain(quoted);
         expect(JSON.stringify(answer)).not.toContain(serverPath);
      });
   }

   it("keeps the compile 400 of a schema read whose fatal error its instance survived", async () => {
      const env = environment();
      const connection = await opened(env);
      failLikeDuckDB(handleOf(connection), INTERNAL_ERROR, () => true, {
         invalidates: false,
      });
      const runtime = new Runtime({
         urlReader: { readURL: async () => "" },
         config: env.malloyConfig,
      });

      const failure = await runtime
         .loadQuery(`run: plain.sql("SELECT 1 AS x") -> { select: * }`)
         .getSQL()
         .then(
            () => undefined,
            (error: unknown) => error,
         );

      expect(failure).toBeInstanceOf(MalloyError);
      expect(hardClose.isInvalidatedDuckDBConnection(connection)).toBe(false);
      const answer = answerOf(failure);
      expect(answer.status).toBe(400);
      expect(answer.json.reason).not.toBe("CONNECTION_CRASHED_BY_QUERY");
   });

   const s3Attachment = {
      name: "store",
      type: "s3" as const,
      s3Connection: {
         accessKeyId: "AKIAFAKE",
         secretAccessKey: "fake",
         region: "us-east-1",
      },
   };
   const attachingConnection = (attached: boolean) => ({
      name: "attaching",
      type: "duckdb" as const,
      duckdbConnection: attached
         ? { attachedDatabases: [s3Attachment] }
         : { setupSQL: "SELECT 1" },
   });

   /** Every instance's LOAD httpfs, the attach's own, fails with what `failure` makes; it never reaches DuckDB, so no network. */
   function failingAttach(failure: (native: NativeConnection) => Error) {
      const run = NativeConnection.prototype.run;
      const seen = { loads: 0 };
      const spy = spyOn(NativeConnection.prototype, "run").mockImplementation(
         function (this: NativeConnection, sql: string, ...rest: unknown[]) {
            if (/^LOAD httpfs/.test(sql)) {
               seen.loads++;
               return Promise.reject(failure(this));
            }
            return (run as (...args: unknown[]) => ReturnType<typeof run>).call(
               this,
               sql,
               ...rest,
            );
         } as typeof run,
      );
      return { seen, restore: () => spy.mockRestore() };
   }

   it("latches a connection whose own attach step kills its instance: every request answers 424 CONNECTION_SETUP_CRASHED, none rerun it, nothing lists it, an unrelated edit leaves it and its own edit opens fresh", async () => {
      const env = buildEnvironmentMalloyConfig(
         [attachingConnection(true)],
         envPath,
         false,
         {},
      );
      releases.push(() => env.releaseConnections().catch(() => {}));
      const deaths: unknown[] = [];
      const unsubscribe = hardClose.onDuckDBInstanceDead((dead) =>
         deaths.push(dead),
      );
      const attach = failingAttach((native) => {
         invalidateInstanceOf(native);
         return new Error(INTERNAL_ERROR);
      });
      const error = spyOn(logger, "error").mockImplementation(() => logger);
      try {
         const first = await lookup(env, "attaching").catch(
            (thrown: unknown) => thrown,
         );
         // The setup step is not the caller's query: no 400 blames the caller, and no 503 promises a restart helps.
         const answer = answerOf(first);
         expect(answer.status).toBe(424);
         expect(answer.json.reason).toBe("CONNECTION_SETUP_CRASHED");
         expect(answer.json.message).not.toContain(INTERNAL_ERROR);
         expect(answer.headers).toBeUndefined();
         expect(deaths).toHaveLength(1);
         expect(heldDownConnections()).toEqual([]);
         const codes = (error.mock.calls as unknown[][]).map(
            ([, meta]) => meta as { code?: string } | undefined,
         );
         expect(codes).toContainEqual(
            expect.objectContaining({
               code: "duckdb_connection_setup_crashed",
               fatalType: "INTERNAL",
               connection: "attaching",
               owner: "environment",
               root: envPath,
               kind: "duckdb",
            }),
         );
         expect(
            codes.filter(
               (meta) => meta?.code === "duckdb_connection_setup_crashed",
            ),
         ).toHaveLength(1);
         expect(codes.map((meta) => meta?.code)).not.toContain(
            "duckdb_connection_unrecoverable",
         );

         // Later requests of the generation build no instance and rerun nothing.
         for (let i = 0; i < 2; i++) {
            await expect(lookup(env, "attaching")).rejects.toBeInstanceOf(
               ConnectionSetupCrashedError,
            );
         }
         expect(deaths).toHaveLength(1);
         expect(attach.seen.loads).toBe(1);

         // An edit of another connection rebuilds the generation, not this connection's config: it stays latched.
         env.retire();
         const unrelated = buildEnvironmentMalloyConfig(
            [
               attachingConnection(true),
               {
                  name: "other",
                  type: "duckdb" as const,
                  duckdbConnection: { setupSQL: "SELECT 2" },
               },
            ],
            envPath,
            false,
            {},
         );
         releases.push(() => unrelated.releaseConnections().catch(() => {}));
         await expect(lookup(unrelated, "attaching")).rejects.toBeInstanceOf(
            ConnectionSetupCrashedError,
         );
         expect(deaths).toHaveLength(1);
         expect(attach.seen.loads).toBe(1);
         // The unrelated connection itself is unaffected.
         expect(
            (await (await lookup(unrelated, "other")).runSQL("SELECT 1 AS one"))
               .rows,
         ).toEqual([{ one: 1 }]);
      } finally {
         attach.restore();
         error.mockRestore();
         unsubscribe();
      }

      // An edit of the connection itself is a different config: it opens fresh.
      const edited = buildEnvironmentMalloyConfig(
         [attachingConnection(false)],
         envPath,
         false,
         {},
      );
      releases.push(() => edited.releaseConnections().catch(() => {}));
      const fresh = await lookup(edited, "attaching");
      expect((await fresh.runSQL("SELECT 1 AS one")).rows).toEqual([
         { one: 1 },
      ]);
      expect(heldDownConnections()).toEqual([]);
   });

   it("keeps the 503 and Retry-After of a refusal raised inside its attach step: the attach failure wrap rethrows it", async () => {
      const env = buildEnvironmentMalloyConfig(
         [attachingConnection(true)],
         envPath,
         false,
         {},
      );
      releases.push(() => env.releaseConnections().catch(() => {}));
      const attach = failingAttach(() => new DuckDBInstanceReplacingError());
      try {
         const refused = await lookup(env, "attaching").catch(
            (thrown: unknown) => thrown,
         );

         expect(refused).toBeInstanceOf(DuckDBInstanceReplacingError);
         const answer = answerOf(refused);
         expect(answer.status).toBe(503);
         expect(answer.json.reason).toBe("CONNECTION_REPLACING");
         expect(answer.headers).toEqual({ "Retry-After": "5" });
         // A typed refusal is no setup crash: nothing is latched or listed, and the next lookup runs the step again.
         expect(heldDownConnections()).toEqual([]);
         await expect(lookup(env, "attaching")).rejects.toBeInstanceOf(
            DuckDBInstanceReplacingError,
         );
         expect(attach.seen.loads).toBe(2);
      } finally {
         attach.restore();
      }
   });

   it("retries once onto a fresh instance when the instance dies while the lookup's wrapper is still opening", async () => {
      const env = environment();
      const real = sharing.heldDownRefusal;
      let dying = true;
      const opening = spyOn(sharing, "heldDownRefusal").mockImplementation(
         async (connection) => {
            const refusal = await real(connection);
            if (dying) {
               dying = false;
               await rawSQL(connection, "SELECT 1");
               await kill(connection);
            }
            return refusal;
         },
      );
      try {
         const fresh = await lookup(env);

         expect(isInvalidatedDuckDBConnection(fresh)).toBe(false);
         expect((await fresh.runSQL("SELECT 1 AS one")).rows).toEqual([
            { one: 1 },
         ]);
      } finally {
         opening.mockRestore();
      }
   });

   it("is not replaced when its file was abandoned: the lookup keeps answering DuckDBInstanceUnrecoverableError", async () => {
      const reopened: string[] = [];
      const env = environment((name) => reopened.push(name));
      const first = await opened(env);
      const dead = activeDBOf(first);
      const handle = handleOf(first);
      const run = handle.run.bind(handle);
      // An instance that attached a catalog is abandoned when it dies, with no transaction open.
      await rawSQL(first, "ATTACH ':memory:' AS x");
      await kill(first);
      try {
         expect(await deadInstanceClosed(dead)).toBe("abandoned");

         for (let i = 0; i < 3; i++) {
            await expect(opened(env)).rejects.toBeInstanceOf(
               DuckDBInstanceUnrecoverableError,
            );
         }
         const refused = await opened(env).catch((error: unknown) => error);
         expect(answerOf(refused).status).toBe(503);
         // Only the dead wrapper was evicted; the refused one stays cached.
         expect(reopened).toEqual(["plain"]);
         expect(heldDownConnections()).toHaveLength(1);
      } finally {
         // No real invalidation happened, so the handle can go.
         handle.run = run;
         handle.disconnectSync();
         dead.instance.closeSync();
      }
   });

   it("lists nothing for a refusal through a generation an edit retired, and lists it again through the current one", async () => {
      const retiring = environment();
      const current = environment();
      const first = await opened(retiring);
      const dead = activeDBOf(first);
      const handle = handleOf(first);
      const run = handle.run.bind(handle);
      await rawSQL(first, "ATTACH ':memory:' AS x");
      await kill(first);
      try {
         expect(await deadInstanceClosed(dead)).toBe("abandoned");
         expect(heldDownConnections()).toHaveLength(1);

         // An edit that drops the connection clears the entry, then swaps the generation.
         resetHeldDownConnectionsForTests();
         retiring.retire();

         await expect(opened(retiring)).rejects.toBeInstanceOf(
            DuckDBInstanceUnrecoverableError,
         );
         expect(heldDownConnections()).toEqual([]);

         await expect(opened(current)).rejects.toBeInstanceOf(
            DuckDBInstanceUnrecoverableError,
         );
         expect(heldDownConnections()).toHaveLength(1);
      } finally {
         handle.run = run;
         handle.disconnectSync();
         dead.instance.closeSync();
      }
   });
});

describe("a package's DuckDB sandbox whose instance died", () => {
   const roots: string[] = [];
   const configs: MalloyConfig[] = [];

   afterEach(async () => {
      for (const config of configs.splice(0)) {
         await hardClose.closeMalloyConfig(config).catch(() => {});
      }
      resetDuckDBDeathForTests();
      for (const root of roots.splice(0)) {
         fs.rmSync(root, { recursive: true, force: true });
      }
   });

   function packageConfig(): MalloyConfig {
      const packagePath = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "sandbox-eviction-")),
      );
      roots.push(packagePath);
      const config = (
         Package as unknown as {
            buildPackageMalloyConfig(
               packagePath: string,
               environment: () => MalloyConfig,
            ): MalloyConfig;
         }
      ).buildPackageMalloyConfig(
         packagePath,
         () => new MalloyConfig({ connections: {} }),
      );
      configs.push(config);
      packageRoots.set(config, packagePath);
      return config;
   }
   const packageRoots = new WeakMap<MalloyConfig, string>();
   const sandboxOf = async (config: MalloyConfig) =>
      (await config.connections.lookupConnection("duckdb")) as DuckDBConnection;

   it("is replaced by a lookup with a fresh sandbox, which the release closes alone", async () => {
      const config = packageConfig();
      const first = await sandboxOf(config);
      await first.runSQL("SELECT 1");
      await kill(first);
      const closed = spyOn(first, "close");

      const fresh = await sandboxOf(config);

      expect(fresh).not.toBe(first);
      expect((await fresh.runSQL("SELECT 1 AS one")).rows).toEqual([
         { one: 1 },
      ]);
      expect(await config.connections.lookupConnection()).toBe(fresh);
      const closesBeforeRelease = closed.mock.calls.length;

      await hardClose.closeMalloyConfig(config);

      // Disowned: the release closed the replacement only.
      expect(closed.mock.calls.length).toBe(closesBeforeRelease);
      await expect(fresh.runSQL("SELECT 1")).rejects.toThrow(/closed/);
   });

   it("logs its eviction, and a failed close by type and instance, never by message", async () => {
      const config = packageConfig();
      const first = await sandboxOf(config);
      await first.runSQL("SELECT 1");
      await kill(first);
      const info = spyOn(logger, "info").mockImplementation(() => logger);
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      spyOn(first, "close").mockRejectedValue(
         new TypeError("close failed on 'a quoted value'"),
      );
      try {
         await sandboxOf(config);

         const instance = lockdown.duckDBInstanceId(
            undefined,
            hardClose.invalidatedInstanceOf(first)?.instance,
         );
         expect(instance).toBeNumber();
         expect(info.mock.calls as unknown[][]).toContainEqual([
            "Replacing a DuckDB connection whose instance died, or whose open was refused while the dead instance drained",
            {
               connection: "duckdb",
               origin: "package-sandbox",
               reason: "invalidated",
               instance,
            },
         ]);
         expect(warn.mock.calls as unknown[][]).toContainEqual([
            "Failed to close an evicted DuckDB connection",
            {
               connection: "duckdb",
               origin: "package-sandbox",
               reason: "invalidated",
               instance,
               errorCode: "TypeError",
            },
         ]);
      } finally {
         info.mockRestore();
         warn.mockRestore();
      }
   });

   it("latches a sandbox whose own session setup kills its instance: 424 CONNECTION_SETUP_CRASHED, once, never rerun on a fresh sandbox, and not listed", async () => {
      const config = packageConfig();
      // Every sandbox's step dies in its own statement and throws the killer.
      const setup = interceptSessionSetup(
         packageRoots.get(config)!,
         async (sandbox) => {
            await rawSQL(sandbox, "SELECT 1");
            invalidateInstanceOf(handleOf(sandbox));
            handleOf(sandbox).run = () =>
               Promise.reject(new Error(INTERNAL_ERROR));
            await rawSQL(sandbox, "SELECT 2");
         },
      );
      try {
         const error = await sandboxOf(config).catch((e: unknown) => e);

         expect(error).toBeInstanceOf(ConnectionSetupCrashedError);
         expect(answerOf(error).json.reason).toBe("CONNECTION_SETUP_CRASHED");
         await expect(sandboxOf(config)).rejects.toBeInstanceOf(
            ConnectionSetupCrashedError,
         );
         expect(setup.calls).toHaveLength(1);
         expect(heldDownConnections()).toEqual([]);
      } finally {
         setup.restore();
      }
   });

   it("latches nothing for a killer that reaches the sandbox's setup late on an instance a sibling statement already killed: the sandbox is replaced once", async () => {
      const config = packageConfig();
      let wrapper: DuckDBConnection | undefined;
      let entered!: () => void;
      const inFlight = new Promise<void>((resolve) => (entered = resolve));
      let releaseStep!: () => void;
      const held = new Promise<void>((resolve) => (releaseStep = resolve));
      const setup = interceptSessionSetup(
         packageRoots.get(config)!,
         async (sandbox) => {
            wrapper = sandbox;
            await rawSQL(sandbox, "SELECT 1");
            // The step's own statement is in flight when a sibling's kills the instance, and fails with a killer's text afterwards.
            handleOf(sandbox).run = async () => {
               entered();
               await held;
               throw new Error(INTERNAL_ERROR);
            };
            await rawSQL(sandbox, "SELECT 2");
         },
         { once: true },
      );
      try {
         const first = sandboxOf(config).catch((thrown: unknown) => thrown);
         await inFlight;
         const sibling = withDuckDBIsolationScope(
            {
               owner: "package",
               root: packageRoots.get(config)!,
               kind: "sandbox",
            },
            () =>
               new DuckDBConnection({
                  ...(wrapper as unknown as { normalized: object }).normalized,
               } as never),
         );
         await rawSQL(sibling, "SELECT 1");
         handleOf(sibling).run = () =>
            Promise.reject(new Error(INVALIDATED_ERROR));
         await rawSQL(sibling, "SELECT 3").catch(() => {});
         releaseStep();

         const answered = await first;
         expect(answered).not.toBeInstanceOf(ConnectionSetupCrashedError);
         expect(answered).toBe(setup.calls[1]);
         await sibling.close();
      } finally {
         setup.restore();
      }
   });

   it("replaces a sandbox that died inside its session setup, though the step swallowed the error", async () => {
      const config = packageConfig();
      // A step that meets the death and answers normally, as a failed check does.
      const setup = interceptSessionSetup(
         packageRoots.get(config)!,
         async (sandbox) => {
            await rawSQL(sandbox, "SELECT 1");
            await killBySibling(sandbox);
         },
         { once: true },
      );
      try {
         const sandbox = await sandboxOf(config);

         expect(isInvalidatedDuckDBConnection(sandbox)).toBe(false);
         expect(setup.calls).toHaveLength(2);
         expect(sandbox).toBe(setup.calls[1]);
         expect((await sandbox.runSQL("SELECT 1 AS one")).rows).toEqual([
            { one: 1 },
         ]);
      } finally {
         setup.restore();
      }
   });

   it("throws DuckDBInstanceReplacingError when its replacement dies too, after one retry", async () => {
      const config = packageConfig();
      const first = await sandboxOf(config);
      await first.runSQL("SELECT 1");
      await kill(first);
      // Every sandbox dies in its first statement, which the step swallows, as a failed check does.
      const setup = interceptSessionSetup(
         packageRoots.get(config)!,
         async (sandbox) => {
            await rawSQL(sandbox, "SELECT 1");
            invalidateInstanceOf(handleOf(sandbox));
            handleOf(sandbox).run = () =>
               Promise.reject(new Error(INVALIDATED_ERROR));
            await rawSQL(sandbox, "SELECT 2").catch(() => {});
         },
      );
      try {
         const error = await sandboxOf(config).catch((e: unknown) => e);

         expect(error).toBeInstanceOf(DuckDBInstanceReplacingError);
         expect(setup.calls).toHaveLength(2);
      } finally {
         setup.restore();
      }
   });
});
