// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * F-16: every Snowflake connection Publisher builds reads integers and
 * timestamps as a stored (DuckDB) copy answers them, so a live answer equals
 * the served one. The driver values are snowflake-sdk's own
 * (test_helpers/fake_snowflake.ts).
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { SingleConnectionRuntime } from "@malloydata/malloy";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import fs from "fs/promises";
import { readFileSync } from "fs";
import os from "os";
import path from "path";
import snowflake from "snowflake-sdk";
import type { components } from "../../api";
import { getSnowflakeApplicationName } from "../../config";
import { bigIntReplacer } from "../query/json_utils";
import { driverValue, fakeSnowflake } from "../../test_helpers/fake_snowflake";
import { installSettings } from "../../test_helpers/settings_env";
import { buildEnvironmentMalloyConfig } from "./connection";
import { createEnvironmentConnections } from "../../test_helpers/environment_connections";
import {
   buildSnowflakeConnection,
   buildSnowflakeConnOptions,
   normalizeSnowflakeValue,
   PublisherSnowflakeConnection,
} from "./snowflake_connection";

type ApiConnection = components["schemas"]["Connection"];

const KEY = "-----BEGIN PRIVATE KEY-----MIIB-----END PRIVATE KEY-----";
const BASE = {
   account: "test-account",
   username: "test-user",
   warehouse: "test-warehouse",
};

// 2026-01-15T18:00:00Z; a TIMESTAMP_TZ's wire value carries its offset as
// an index, 1440 + minutes (-08:00 is 960).
const EPOCH = "1768500000.000";
const TZ_MINUS_8 = `${EPOCH} 960`;
const BIG = "4530000000000225187";

/**
 * adbc-shim/application_names.txt: each name and whether it is accepted, the
 * list adbc-shim/selftest.c checks the shim against.
 */
function applicationNameFixture(): { name: string; accepted: boolean }[] {
   const text = readFileSync(
      path.join(__dirname, "../../../adbc-shim/application_names.txt"),
      "utf8",
   );
   // A Windows checkout may convert the file to CRLF; the "\r" is the line
   // ending there, not part of the name.
   return text
      .split(/\r?\n/)
      .filter((line) => line.length > 0 && !line.startsWith("#"))
      .map((line) => ({
         accepted: line[0] === "+",
         name: line
            .slice(1)
            .replace(/\\(n|t|\\)/g, (_, c: string) =>
               c === "n" ? "\n" : c === "t" ? "\t" : "\\",
            ),
      }));
}

describe("buildSnowflakeConnOptions", () => {
   it("reads integers as the connector's default does, on the password path", () => {
      const options = buildSnowflakeConnOptions("sf", {
         ...BASE,
         password: "pw",
      });
      expect(options).toEqual({
         ...BASE,
         password: "pw",
         jsTreatIntegerAsBigInt: true,
      });
   });

   it("reads integers as the connector's default does, on the key-pair path", () => {
      const options = buildSnowflakeConnOptions("sf", {
         ...BASE,
         privateKey: KEY,
         privateKeyPass: "phrase",
         role: "r",
         database: "db",
         schema: "s",
      });
      expect(options).toMatchObject({
         ...BASE,
         authenticator: "SNOWFLAKE_JWT",
         privateKeyPass: "phrase",
         role: "r",
         database: "db",
         schema: "s",
         jsTreatIntegerAsBigInt: true,
      });
      expect(options.privateKey).toContain("BEGIN PRIVATE KEY");
   });

   it("uses the key pair when both a key and a password are set", () => {
      const options = buildSnowflakeConnOptions("sf", {
         ...BASE,
         privateKey: KEY,
         password: "pw",
      });
      expect(options.authenticator).toBe("SNOWFLAKE_JWT");
      expect(options.jsTreatIntegerAsBigInt).toBe(true);
   });

   it("drops explicit nulls, which would break the connection's digest", () => {
      const options = buildSnowflakeConnOptions("sf", {
         ...BASE,
         password: "pw",
         privateKey: null,
         privateKeyPass: null,
         database: null,
         schema: null,
         role: null,
      } as unknown as components["schemas"]["SnowflakeConnection"]);
      for (const field of [
         "privateKey",
         "privateKeyPass",
         "database",
         "schema",
         "role",
         "authenticator",
      ]) {
         expect(field in options).toBe(false);
      }
   });

   it("refuses a connection with neither a password nor a key", () => {
      expect(() => buildSnowflakeConnOptions("sf", { ...BASE })).toThrow(
         /privateKey or password is required for connection sf/,
      );
      expect(() =>
         buildSnowflakeConnOptions("sf", { ...BASE, warehouse: "" }),
      ).toThrow(/warehouse is required/);
   });
});

describe("the client application a Snowflake session reports", () => {
   let restoreSettings: (() => void) | undefined;
   const installEnv = (env: Record<string, string>): void => {
      restoreSettings?.();
      restoreSettings = installSettings({ env }).restore;
   };
   afterEach(() => {
      restoreSettings?.();
      restoreSettings = undefined;
   });

   it("is left to the driver when unset", () => {
      installEnv({});
      const options = buildSnowflakeConnOptions("sf", {
         ...BASE,
         password: "pw",
      });
      expect("application" in options).toBe(false);
   });

   it("is PUBLISHER_SNOWFLAKE_APPLICATION_NAME on the password and key-pair paths", () => {
      installEnv({ PUBLISHER_SNOWFLAKE_APPLICATION_NAME: "Credible_Credible" });
      for (const auth of [{ password: "pw" }, { privateKey: KEY }]) {
         const options = buildSnowflakeConnOptions("sf", { ...BASE, ...auth });
         expect(options.application).toBe("Credible_Credible");
      }
   });

   it("reaches every Snowflake connection an environment builds", async () => {
      installEnv({ PUBLISHER_SNOWFLAKE_APPLICATION_NAME: "Credible_Credible" });
      const root = await fs.mkdtemp(path.join(os.tmpdir(), "sf-app-spec-"));
      const configs: ApiConnection[] = [
         {
            name: "sf_password",
            type: "snowflake",
            snowflakeConnection: { ...BASE, password: "pw" },
         },
         {
            name: "sf_key_pair",
            type: "snowflake",
            snowflakeConnection: { ...BASE, privateKey: KEY },
         },
      ];
      const { malloyConnections, releaseConnections } =
         await createEnvironmentConnections(configs, root);
      try {
         for (const config of configs) {
            const { connOptions } = malloyConnections.get(
               config.name!,
            ) as unknown as { connOptions: Record<string, unknown> };
            expect(connOptions.application).toBe("Credible_Credible");
         }
      } finally {
         await releaseConnections();
         await fs.rm(root, { recursive: true, force: true });
      }
   });

   it("leaves each statement's QUERY_TAG as it was", async () => {
      // Query metadata reaches Snowflake as a per-statement QUERY_TAG
      // parameter, and snowflake-sdk overwrites that parameter when the
      // connection sets `queryTag` (statement.js). `application` is a login
      // field the statement path never reads, so the tag a deployment's
      // query metadata asks for must arrive unchanged beside it. The real
      // executor runs; only its pool is replaced, recording each execute.
      installEnv({
         PUBLISHER_SNOWFLAKE_APPLICATION_NAME: "Credible_Credible",
      });
      const connection = buildSnowflakeConnection("sf", {
         ...BASE,
         password: "pw",
      });
      const executed: { sqlText: string; parameters?: unknown }[] = [];
      const fakeConn = {
         execute: (statement: {
            sqlText: string;
            parameters?: unknown;
            complete: (err: unknown, stmt: unknown, rows: unknown[]) => void;
         }) => {
            executed.push({
               sqlText: statement.sqlText,
               parameters: statement.parameters,
            });
            statement.complete(undefined, {}, [{ X: 1 }]);
            return { cancel: () => {} };
         },
      };
      const internals = connection as unknown as {
         connOptions: Record<string, unknown>;
         executor: { pool_: unknown };
      };
      expect(internals.connOptions.application).toBe("Credible_Credible");
      expect(internals.connOptions.queryTag).toBeUndefined();
      const realPool = internals.executor.pool_;
      internals.executor.pool_ = {
         use: async (fn: (conn: unknown) => Promise<unknown>) => fn(fakeConn),
         drain: async () => {},
         clear: () => {},
      };
      try {
         const metadata = { credible_app: "credible", org: "o1" };
         await connection.runSQL("SELECT 1", { queryMetadata: metadata });
         const select = executed.find(({ sqlText }) => sqlText === "SELECT 1");
         expect(select?.parameters).toEqual({
            QUERY_TAG: JSON.stringify(metadata),
         });
      } finally {
         internals.executor.pool_ = realPool;
         await connection.close();
      }
   });

   it("accepts exactly the names snowflake-sdk accepts", () => {
      // snowflake-sdk validates the name when a connection is created, with
      // no network, so a value it refuses would fail every Snowflake
      // connection. The setting must refuse the same values, no more, and so
      // must the ADBC shim: adbc-shim/selftest.c reads the same list.
      snowflake.configure({ logLevel: "OFF" });
      const names = applicationNameFixture();
      expect(names.some(({ accepted }) => accepted)).toBe(true);
      expect(names.some(({ accepted }) => !accepted)).toBe(true);
      for (const { name, accepted } of names) {
         let sdkAccepts = true;
         try {
            snowflake.createConnection({
               ...BASE,
               password: "pw",
               application: name,
            });
         } catch {
            sdkAccepts = false;
         }
         let publisherAccepts = true;
         try {
            installEnv({ PUBLISHER_SNOWFLAKE_APPLICATION_NAME: name });
            expect(getSnowflakeApplicationName()).toBe(name);
         } catch {
            publisherAccepts = false;
         }
         expect({ name, sdkAccepts, publisherAccepts }).toEqual({
            name,
            sdkAccepts: accepted,
            publisherAccepts: accepted,
         });
      }
   });
});

describe("every Snowflake connection an environment builds", () => {
   let root: string;
   beforeEach(async () => {
      root = await fs.mkdtemp(path.join(os.tmpdir(), "sf-conn-spec-"));
   });
   afterEach(async () => {
      await fs.rm(root, { recursive: true, force: true });
   });

   const configs: [string, ApiConnection][] = [
      [
         "password",
         {
            name: "sf_password",
            type: "snowflake",
            snowflakeConnection: { ...BASE, password: "pw" },
         },
      ],
      [
         "key pair",
         {
            name: "sf_key_pair",
            type: "snowflake",
            snowflakeConnection: { ...BASE, privateKey: KEY },
         },
      ],
   ];

   for (const [label, config] of configs) {
      it(`is Publisher's, with the connector's integer handling (${label})`, async () => {
         const { malloyConnections, releaseConnections } =
            await createEnvironmentConnections([config], root);
         try {
            const connection = malloyConnections.get(config.name!);
            expect(connection).toBeInstanceOf(PublisherSnowflakeConnection);
            const { connOptions } = connection as unknown as {
               connOptions: Record<string, unknown>;
            };
            expect(connOptions.jsTreatIntegerAsBigInt).toBe(true);
         } finally {
            await releaseConnections();
         }
      });

      it(`is Publisher's on a connection test's lookup too (${label})`, async () => {
         const environment = buildEnvironmentMalloyConfig([config], root);
         try {
            const connection =
               await environment.malloyConfig.connections.lookupConnection(
                  config.name,
               );
            expect(connection).toBeInstanceOf(PublisherSnowflakeConnection);
         } finally {
            await environment.releaseConnections();
         }
      });
   }

   it("builds directly with the same options", async () => {
      const connection = buildSnowflakeConnection("sf", {
         ...BASE,
         password: "pw",
         responseTimeoutMilliseconds: 1234,
      });
      try {
         const internals = connection as unknown as {
            connOptions: Record<string, unknown>;
            timeoutMs: number;
         };
         expect(internals.connOptions.jsTreatIntegerAsBigInt).toBe(true);
         expect(internals.timeoutMs).toBe(1234);
      } finally {
         await connection.close();
      }
   });
});

describe("normalizeSnowflakeValue, over snowflake-sdk's own values", () => {
   it("keeps every digit of an integer past 2^53, as a BigInt", () => {
      const value = driverValue("fixed", BIG);
      // The driver's wrapper serializes as a string, whatever its size.
      expect(JSON.stringify(value)).toBe(`"${BIG}"`);
      expect(normalizeSnowflakeValue(value)).toBe(BigInt(BIG));
      expect(normalizeSnowflakeValue(driverValue("fixed", `-${BIG}`))).toBe(
         -BigInt(BIG),
      );
   });

   it("reads a safe integer as a number, as before", () => {
      expect(normalizeSnowflakeValue(driverValue("fixed", "5"))).toBe(5);
      expect(
         normalizeSnowflakeValue(driverValue("fixed", "9007199254740991")),
      ).toBe(Number.MAX_SAFE_INTEGER);
      expect(
         normalizeSnowflakeValue(driverValue("fixed", "9007199254740992")),
      ).toBe(9007199254740992n);
   });

   it("leaves a scaled NUMBER and a float alone", () => {
      expect(normalizeSnowflakeValue(driverValue("fixed", "5.25", 2))).toBe(
         5.25,
      );
      expect(normalizeSnowflakeValue(driverValue("real", "1.5"))).toBe(1.5);
   });

   it("renders a TIMESTAMP_TZ as its instant in UTC ISO form", () => {
      const value = driverValue("timestamp_tz", TZ_MINUS_8, 3);
      // As live rendered it before: the account's format, the value's offset.
      expect(JSON.stringify(value)).toBe('"2026-01-15 10:00:00.000 -0800"');
      const normalized = normalizeSnowflakeValue(value);
      expect(normalized).toBeInstanceOf(Date);
      expect(JSON.stringify(normalized)).toBe('"2026-01-15T18:00:00.000Z"');
   });

   it("renders TIMESTAMP_NTZ, TIMESTAMP_LTZ and DATE as DuckDB does", () => {
      for (const type of ["timestamp_ntz", "timestamp_ltz"]) {
         const value = driverValue(type, EPOCH, 3);
         expect(JSON.stringify(value)).toBe('"2026-01-15T18:00:00.000+00:00"');
         expect(JSON.stringify(normalizeSnowflakeValue(value))).toBe(
            '"2026-01-15T18:00:00.000Z"',
         );
      }
      const date = driverValue("date", "20468");
      expect(JSON.stringify(date)).toBe('"2026-01-15"');
      expect(JSON.stringify(normalizeSnowflakeValue(date))).toBe(
         '"2026-01-15T00:00:00.000Z"',
      );
   });

   it("passes other values through and walks arrays and plain objects", () => {
      const plain = new Date("2026-01-15T18:00:00Z");
      expect(normalizeSnowflakeValue(plain)).toBe(plain);
      expect(normalizeSnowflakeValue(null)).toBeNull();
      expect(normalizeSnowflakeValue("x")).toBe("x");
      expect(normalizeSnowflakeValue(true)).toBe(true);
      expect(
         normalizeSnowflakeValue({
            a: [driverValue("fixed", BIG)],
            b: { c: driverValue("timestamp_tz", TZ_MINUS_8, 3) },
         }),
      ).toEqual({
         a: [BigInt(BIG)],
         b: { c: new Date("2026-01-15T18:00:00.000Z") },
      });
      // A plain object's own `value` is data, not a driver wrapper.
      expect(normalizeSnowflakeValue({ value: 5n })).toEqual({ value: 5n });
   });
});

/** A live Snowflake connection whose one row holds each kind of value. */
function fakeLiveSnowflake(): PublisherSnowflakeConnection {
   return fakeSnowflake(
      () => [
         {
            total: driverValue("fixed", BIG),
            n: driverValue("fixed", "5"),
            at: driverValue("timestamp_tz", TZ_MINUS_8, 3),
            day: driverValue("date", "20468"),
         },
      ],
      [
         { name: "total", type: "NUMBER(38,0)" },
         { name: "n", type: "NUMBER(38,0)" },
         { name: "at", type: "TIMESTAMP_TZ(9)" },
         { name: "day", type: "DATE" },
      ],
   );
}

describe("a live Snowflake answer equals the served one", () => {
   it("gives the same compact JSON as the DuckDB copy of the same row", async () => {
      const live = fakeLiveSnowflake();
      const liveRuntime = new SingleConnectionRuntime({ connection: live });
      const liveResult = await liveRuntime
         .loadQuery(
            `run: snowflake.sql("""SELECT total, n, at, day FROM t""") -> { select: * }`,
         )
         .run();

      const duckdb = new DuckDBConnection("duckdb", ":memory:");
      try {
         // A storage= copy is DuckDB: a HUGEINT read of the stored integer,
         // the instant as TIMESTAMPTZ, the DATE as DATE.
         const servedResult = await new SingleConnectionRuntime({
            connection: duckdb,
         })
            .loadQuery(
               `run: duckdb.sql("""SELECT ${BIG}::HUGEINT AS total, 5::BIGINT AS n, TIMESTAMPTZ '2026-01-15 10:00:00-08' AS "at", DATE '2026-01-15' AS "day" """) -> { select: * }`,
            )
            .run();

         const liveJson = JSON.stringify(liveResult.data.value, bigIntReplacer);
         const servedJson = JSON.stringify(
            servedResult.data.value,
            bigIntReplacer,
         );
         // Column order is the fake DESCRIBE's, so compare as objects.
         expect(JSON.parse(liveJson)).toEqual([
            {
               total: BIG,
               n: 5,
               at: "2026-01-15T18:00:00.000Z",
               day: "2026-01-15T00:00:00.000Z",
            },
         ]);
         expect(JSON.parse(liveJson)).toEqual(JSON.parse(servedJson));

         // The full result keeps every digit of the bigint field too.
         const cell = (liveResult.data.value[0] as Record<string, unknown>)
            .total;
         expect(cell).toBe(BigInt(BIG));
      } finally {
         await duckdb.close();
         await live.close();
      }
   });

   it("normalizes a streamed row as it does a batch", async () => {
      const connection = fakeSnowflake(() => [
         { total: driverValue("fixed", BIG) },
      ]);
      try {
         const rows = [];
         for await (const row of connection.runSQLStream("SELECT 1")) {
            rows.push(row);
         }
         expect(rows).toEqual([{ total: BigInt(BIG) }]);
      } finally {
         await connection.close();
      }
   });
});

/**
 * R-08: a `.sql()` source's schema is read by creating a session-scoped TEMP
 * VIEW and describing it. The fake pool below behaves as generic-pool's FIFO
 * pool does once it holds two idle sessions: each `use()` takes the session
 * idle the longest, so consecutive statements land on different sessions.
 * Each session sees only the temp views it created, as Snowflake's do.
 */
describe("a .sql() source's schema read on a pooled Snowflake connection", () => {
   type Session = { id: number; views: Set<string>; variant: Set<string> };

   function pooledFake() {
      const connection = new PublisherSnowflakeConnection("snowflake", {
         connOptions: { ...BASE, password: "pw" },
         poolOptions: { min: 0, max: 1 },
      });
      const idle: Session[] = [1, 2, 3].map((id) => ({
         id,
         views: new Set(),
         variant: new Set(),
      }));
      const log: { session: number; sql: string }[] = [];
      const destroyed: number[] = [];
      const pool_ = {
         acquire: async () => idle.shift() as Session,
         release: async (s: Session) => {
            idle.push(s);
         },
         destroy: async (s: Session) => {
            destroyed.push(s.id);
         },
      };
      const _execute = async (sql: string, s: Session) => {
         // Yield, so concurrent reads interleave as they would on a network.
         await new Promise((resolve) => setTimeout(resolve, 0));
         log.push({ session: s.id, sql });
         const tempRead = /\bfrom (tt\w+)/i.exec(sql);
         if (tempRead && !s.views.has(tempRead[1].toUpperCase())) {
            throw new Error(
               `Table '${tempRead[1].toUpperCase()}' does not exist or not authorized.`,
            );
         }
         if (tempRead) return [{ PATH: "o.k", TYPE: "decimal" }];
         if (sql.includes("missing_table")) {
            throw new Error("Object 'MISSING_TABLE' does not exist.");
         }
         const create = /CREATE OR REPLACE TEMP VIEW (\w+)/i.exec(sql);
         if (create) {
            s.views.add(create[1].toUpperCase());
            if (sql.includes("variant_src")) {
               s.variant.add(create[1].toUpperCase());
            }
            return [];
         }
         const describe = /^\s*DESCRIBE TABLE (\w+)/i.exec(sql);
         if (describe) {
            const name = describe[1].toUpperCase();
            if (!s.views.has(name)) {
               throw new Error(
                  `SQL compilation error:\nTable '${name}' does not exist or not authorized.`,
               );
            }
            return s.variant.has(name)
               ? [{ name: "o", type: "VARIANT" }]
               : [
                    { name: "id", type: "NUMBER(38,0)" },
                    { name: "label", type: "VARCHAR(16777216)" },
                 ];
         }
         return [];
      };
      const executor = {
         pool_,
         ensureSessionInitialized: async () => {},
         _execute,
         // The connector's own pooled calls: one session per statement.
         async batch(sql: string) {
            const s = await pool_.acquire();
            try {
               const rows = await _execute(sql, s);
               await pool_.release(s);
               return rows;
            } catch (e) {
               await pool_.destroy(s);
               throw e;
            }
         },
         async tryBatch(sql: string) {
            const s = await pool_.acquire();
            try {
               return await _execute(sql, s);
            } catch {
               return undefined;
            } finally {
               await pool_.release(s);
            }
         },
         done: async () => {},
      };
      (connection as unknown as { executor: unknown }).executor = executor;
      return { connection, log, idle, destroyed };
   }

   const REF = {
      connection: "snowflake",
      selectStr: "SELECT id, label FROM looker.sf_types",
   };

   it("fails the upstream way: the DESCRIBE lands on another session", async () => {
      const { connection, log } = pooledFake();
      const upstream = Object.getPrototypeOf(
         PublisherSnowflakeConnection.prototype,
      ) as PublisherSnowflakeConnection;
      await expect(
         upstream.fetchSelectSchema.call(connection, REF),
      ).rejects.toThrow(/Table 'TT[0-9A-F]+' does not exist or not authorized/);
      expect(log.map((l) => l.session)).toEqual([1, 2]);
   });

   it("reads the schema on the session that created the temp view, and returns it", async () => {
      const { connection, log, idle, destroyed } = pooledFake();
      const def = await connection.fetchSelectSchema(REF);
      expect(def.fields.map((f) => [f.name, f.type])).toEqual([
         ["id", "number"],
         ["label", "string"],
      ]);
      expect(log.map((l) => l.session)).toEqual([1, 1]);
      expect(log[0].sql).toMatch(/^CREATE OR REPLACE TEMP VIEW tt/);
      expect(log[1].sql).toMatch(/^DESCRIBE TABLE tt/);
      // The session goes back to the pool; nothing was destroyed.
      expect(idle.map((s) => s.id).sort()).toEqual([1, 2, 3]);
      expect(destroyed).toEqual([]);
   });

   it("destroys the borrowed session when the read fails, as pool.use() would", async () => {
      const { connection, idle, destroyed } = pooledFake();
      await expect(
         connection.fetchSelectSchema({
            ...REF,
            selectStr: "SELECT * FROM missing_table",
         }),
      ).rejects.toThrow(/MISSING_TABLE/);
      expect(destroyed).toEqual([1]);
      expect(idle.map((s) => s.id)).toEqual([2, 3]);
   });

   it("keeps concurrent reads each on its own session", async () => {
      const { connection, log, idle } = pooledFake();
      const [a, b] = await Promise.all([
         connection.fetchSelectSchema(REF),
         connection.fetchSelectSchema({
            ...REF,
            selectStr: "SELECT id, label FROM looker.other",
         }),
      ]);
      expect(a.fields.map((f) => f.name)).toEqual(["id", "label"]);
      expect(b.fields.map((f) => f.name)).toEqual(["id", "label"]);
      // Both reads interleaved, each CREATE and DESCRIBE on one session.
      const byView = new Map<string, Set<number>>();
      for (const { session, sql } of log) {
         const view = /\b(tt\w+)/i.exec(sql)?.[1] ?? "";
         byView.set(view, new Set([...(byView.get(view) ?? []), session]));
      }
      expect(byView.size).toBe(2);
      for (const sessions of byView.values()) expect(sessions.size).toBe(1);
      expect(new Set([...byView.values()].map((v) => [...v][0])).size).toBe(2);
      expect(idle).toHaveLength(3);
   });

   it("samples a VARIANT column on the session that created the temp view", async () => {
      const { connection, log } = pooledFake();
      const def = await connection.fetchSelectSchema({
         ...REF,
         selectStr: "SELECT o FROM variant_src",
      });
      expect(def.fields.map((f) => f.name)).toEqual(["o"]);
      // CREATE, DESCRIBE, then at least one sampling query, all on session 1.
      expect(log.length).toBeGreaterThanOrEqual(3);
      expect(log.some((l) => /TABLESAMPLE|limit/i.test(l.sql))).toBe(true);
      expect(new Set(log.map((l) => l.session))).toEqual(new Set([1]));
   });

   it("reads unpinned when the connector calls an executor method it does not pin", async () => {
      const { connection, idle, destroyed } = pooledFake();
      const executor = (connection as unknown as { executor: object })
         .executor as Record<string, unknown>;
      executor.describeTemp = async (sql: string) =>
         (executor.batch as (s: string) => Promise<unknown>)(sql);
      const upstream = Object.getPrototypeOf(
         PublisherSnowflakeConnection.prototype,
      ) as { schemaFromTablePath: unknown };
      const original = upstream.schemaFromTablePath;
      // A newer connector whose read reaches a method the pin lacks.
      upstream.schemaFromTablePath = async function (
         this: { executor: Record<string, (s: string) => Promise<unknown>> },
         tablePath: string,
         structDef: { fields: unknown[] },
      ) {
         await this.executor.describeTemp(`SELECT 1 /* ${tablePath} */`);
         structDef.fields.push({ name: "x", type: "number" });
      };
      try {
         const def = await connection.fetchSelectSchema(REF);
         expect(def.fields.map((f) => f.name)).toEqual(["x"]);
         expect(destroyed).toEqual([]);
         expect(idle).toHaveLength(3);
      } finally {
         upstream.schemaFromTablePath = original;
      }
   });

   it("keeps a connector without the pool internals on the upstream path", async () => {
      const connection = fakeSnowflake(
         () => [],
         [{ name: "id", type: "NUMBER(38,0)" }],
      );
      try {
         const def = await connection.fetchSelectSchema(REF);
         expect(def.fields.map((f) => f.name)).toEqual(["id"]);
      } finally {
         await connection.close();
      }
   });
});
