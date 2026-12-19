// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A model-level `<attachment>.<blob>` table on an Azure SAS attachment reads
 * through a secret of its own, scoped to the attachment's account and
 * directory, as a quoted, account-qualified `az://` path: the table compiles,
 * the SAS token stays out of the compiled SQL, the model and the answers, and
 * one container and folder on two accounts never share a secret.
 *
 * Nothing reaches Azure: the schema read (`DESCRIBE SELECT * FROM <path>`)
 * and the query are answered by a stub, which first has DuckDB parse the
 * statement, so a path DuckDB cannot parse still fails.
 */
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { Runtime } from "@malloydata/malloy";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import type { components } from "../api";
import { testFileURL } from "../test_helpers/test_file_url";
import { buildEnvironmentMalloyConfig } from "./connections/connection";
import {
   allowedForLockdown,
   assertStatementAllowed,
   duckDBInstanceOf,
   runInternalSQL,
} from "./duckdb/duckdb_lockdown";

type AttachedDatabase = components["schemas"]["AttachedDatabase"];

const TOKEN_A = "sv=2024-01-01&sr=c&sp=rl&sig=TOKENAAAA%2Bsecret%3D";
const TOKEN_B = "sv=2024-01-01&sr=c&sp=rl&sig=TOKENBBBB%2Bother%3D";
const TOKEN_E = "sv=2024-01-01&sr=c&sp=rl&sig=TOKENEEEE%2Beast%3D";
const TOKEN_W = "sv=2024-01-01&sr=c&sp=rl&sig=TOKENWWWW%2Bwest%3D";
const TOKENS = ["TOKENAAAA", "TOKENBBBB", "TOKENEEEE", "TOKENWWWW"];

const ACCT1 = "acct1.blob.core.windows.net";
const ACCT2 = "acct2.blob.core.windows.net";

function sas(name: string, url: string) {
   return {
      name,
      type: "azure" as const,
      azureConnection: { authType: "sas_token" as const, sasUrl: url },
   };
}

/** Two directories on one account, and one container and folder on two accounts. */
const ATTACHED = [
   sas("sales", `https://${ACCT1}/c1/sales/*.parquet?${TOKEN_A}`),
   sas("ops", `https://${ACCT1}/c2/ops/2026/?${TOKEN_B}`),
   sas("east", `https://${ACCT1}/shared/data/?${TOKEN_E}`),
   sas("west", `https://${ACCT2}/shared/data/?${TOKEN_W}`),
];

function azConnection(
   name: string,
   attachedDatabases: readonly AttachedDatabase[] = ATTACHED,
) {
   return {
      name,
      type: "duckdb" as const,
      duckdbConnection: { attachedDatabases: [...attachedDatabases] },
   };
}

function spn(name: string, accountName: string, fileUrl: string) {
   return {
      name,
      type: "azure" as const,
      azureConnection: {
         authType: "service_principal" as const,
         tenantId: "tenant",
         clientId: "client",
         clientSecret: `SPNSECRET_${name}`,
         accountName,
         fileUrl,
      },
   };
}

/**
 * One container and folder, `shared/data/`, on four accounts: two service
 * principals (one spelled `https://`, one `abfss://…@…dfs…`), one short
 * `az://` form that takes its account from `accountName`, and a SAS.
 */
const MIXED = [
   spn(
      "p3",
      "acct3",
      "https://acct3.blob.core.windows.net/shared/data/*.parquet",
   ),
   spn("p4", "acct4", "abfss://shared@acct4.dfs.core.windows.net/data/"),
   spn("p6", "acct6", "az://shared/data/x.parquet"),
   sas("s5", `https://acct5.blob.core.windows.net/shared/data/?${TOKEN_A}`),
];

/** Two service principals on two accounts that spell one short directory alike. */
const SAME_SHORT_SPELLING = [
   spn("d7", "acct7", "az://shared/data/"),
   spn("d8", "acct8", "az://shared/data/x.csv"),
];

/** The secret name an attachment of connection `az` in environment `envA` gets. */
const SECRET = (attachment: string, connection = "az") =>
   // DuckDB folds a secret's name to lower case.
   new RegExp(
      `^secret_azure_envA_${connection}_${attachment}_[0-9a-f]{12}$`,
      "i",
   );

type Raw = (
   sql: string,
   ...rest: unknown[]
) => Promise<{ rows: Record<string, unknown>[] }>;

describe("an Azure SAS attachment's tables", () => {
   let root: string;
   let env: ReturnType<typeof buildEnvironmentMalloyConfig>;
   let az: DuckDBConnection;
   let restore: () => void;
   const ran: string[] = [];

   beforeEach(async () => {
      root = fs.mkdtempSync(path.join(os.tmpdir(), "azure-sas-"));
      env = buildEnvironmentMalloyConfig(
         [
            azConnection("az"),
            azConnection("azmix", MIXED),
            azConnection("azdup", SAME_SHORT_SPELLING),
         ],
         root,
         false,
         { environmentName: "envA" },
      );
      az = (await env.malloyConfig.connections.lookupConnection(
         "az",
      )) as DuckDBConnection;
      await az.runSQL("SELECT 1");
      // Spied where it is defined (db-duckdb's DuckDBCommon), not on the
      // subclass that inherits it: a restored spy on an inherited method
      // leaves an own copy behind on the subclass's prototype.
      const definedOn = Object.getPrototypeOf(DuckDBConnection.prototype) as {
         runRawSQL: Raw;
      };
      const raw = definedOn.runRawSQL;
      const spy = spyOn(definedOn, "runRawSQL").mockImplementation(
         async function (
            this: DuckDBConnection,
            sql: string,
            ...rest: unknown[]
         ) {
            if (
               !/^\s*(?:DESCRIBE\s+)?SELECT\b/i.test(sql) ||
               !/\b(?:az|https?):\/\//.test(sql) ||
               /which_secret|duckdb_secrets/.test(sql)
            ) {
               return raw.call(this, sql, ...rest);
            }
            // The locked instance's gate still reads what the stub answers.
            await assertStatementAllowed(this, sql);
            ran.push(sql);
            const body = sql.replace(/^\s*DESCRIBE\s+/i, "");
            const parsed = await raw.call(
               this,
               `SELECT json_serialize_sql('${body.replace(/'/g, "''")}') AS j`,
            );
            const json = JSON.parse(String(parsed.rows[0].j)) as {
               error?: boolean;
               error_message?: string;
            };
            if (json.error) throw new Error(json.error_message);
            return /^\s*DESCRIBE/i.test(sql)
               ? { rows: [{ column_name: "amount", column_type: "INTEGER" }] }
               : { rows: [{ amount: 7 }] };
         } as never,
      );
      restore = () => spy.mockRestore();
   });

   afterEach(async () => {
      restore();
      ran.length = 0;
      await env.releaseConnections().catch(() => {});
      fs.rmSync(root, { recursive: true, force: true });
   });

   async function secrets(on: DuckDBConnection = az) {
      const result = await runInternalSQL(
         on,
         "SELECT name, scope, secret_string FROM duckdb_secrets() WHERE type = 'azure' ORDER BY name",
      );
      return result.rows as {
         name: string;
         scope: string[];
         secret_string: string;
      }[];
   }

   async function secretFor(on: DuckDBConnection, path: string) {
      const result = await runInternalSQL(
         on,
         `SELECT name FROM which_secret('${path}', 'azure')`,
      );
      return (result.rows as { name: string }[])[0]?.name;
   }

   it("gives each attachment its own secret, named for its environment and connection, scoped to its account's directory, with its token redacted", async () => {
      const held = await secrets();
      const scopes = Object.fromEntries(
         ["sales", "ops", "east", "west"].map((a) => [
            a,
            held.find((s) => SECRET(a).test(s.name))?.scope,
         ]),
      );
      expect(scopes).toEqual({
         sales: [`az://${ACCT1}/c1/sales/`],
         ops: [`az://${ACCT1}/c2/ops/2026/`],
         east: [`az://${ACCT1}/shared/data/`],
         west: [`az://${ACCT2}/shared/data/`],
      });
      expect(held).toHaveLength(4);
      const listed = JSON.stringify(held);
      for (const token of TOKENS) expect(listed).not.toContain(token);
      expect(allowedForLockdown(az)).toEqual(
         expect.arrayContaining([
            `az://${ACCT1}/c1/sales/`,
            `az://${ACCT2}/shared/data/`,
         ]),
      );
   });

   it("reads one container and folder on two accounts each through its own account's secret", async () => {
      const held = await secrets();
      const east = held.find((s) => SECRET("east").test(s.name))!.name;
      const west = held.find((s) => SECRET("west").test(s.name))!.name;
      const model = new Runtime({
         connection: az,
         urlReader: {
            readURL: async () =>
               [
                  "source: e is az.table('east.x.parquet')",
                  "source: w is az.table('west.x.parquet')",
               ].join("\n"),
         },
      }).loadModel(new URL(testFileURL("pkg", "m.malloy")));
      const eastSQL = await model.loadQuery("run: e -> { select: * }").getSQL();
      const westSQL = await model.loadQuery("run: w -> { select: * }").getSQL();

      expect(eastSQL).toContain(`'az://${ACCT1}/shared/data/x.parquet'`);
      expect(westSQL).toContain(`'az://${ACCT2}/shared/data/x.parquet'`);
      expect(await secretFor(az, `az://${ACCT1}/shared/data/x.parquet`)).toBe(
         east,
      );
      expect(await secretFor(az, `az://${ACCT2}/shared/data/x.parquet`)).toBe(
         west,
      );
      // A path that names no account is signed by no attachment's secret.
      expect(await secretFor(az, "az://shared/data/x.parquet")).toBeUndefined();
   });

   it("scopes each service principal's secret to its account and directory, beside a SAS on the same container and folder, each read through its own secret", async () => {
      const mix = (await env.malloyConfig.connections.lookupConnection(
         "azmix",
      )) as DuckDBConnection;
      await mix.runSQL("SELECT 1");
      const held = await secrets(mix);
      const own = (attachment: string) =>
         held.find((s) => SECRET(attachment, "azmix").test(s.name));
      const accounts = { p3: "acct3", p4: "acct4", p6: "acct6", s5: "acct5" };
      // A service principal's file URL in an azure-extension spelling is a
      // second scope, so author SQL written in it still reads through it.
      const ownSpelling: Record<string, string> = {
         p4: "abfss://shared@acct4.dfs.core.windows.net/data/",
         p6: "az://shared/data/",
      };
      for (const [attachment, account] of Object.entries(accounts)) {
         const path = `az://${account}.blob.core.windows.net/shared/data/`;
         const second = ownSpelling[attachment];
         expect(own(attachment)?.scope).toEqual(
            second ? [path, second] : [path],
         );
         expect(await secretFor(mix, `${path}x.parquet`)).toBe(
            own(attachment)!.name,
         );
         if (second) {
            expect(await secretFor(mix, `${second}x.parquet`)).toBe(
               own(attachment)!.name,
            );
         }
      }
      expect(held).toHaveLength(4);
      expect(JSON.stringify(held)).not.toContain("SPNSECRET");
      // An https:// spelling is httpfs's: no azure secret signs it.
      expect(
         await secretFor(
            mix,
            "https://acct3.blob.core.windows.net/shared/data/x.parquet",
         ),
      ).toBeUndefined();

      const model = new Runtime({
         connection: mix,
         urlReader: {
            readURL: async () =>
               Object.keys(accounts)
                  .map((a) => `source: ${a}_t is azmix.table('${a}.x.parquet')`)
                  .join("\n"),
         },
      }).loadModel(new URL(testFileURL("pkg", "mix.malloy")));
      for (const [attachment, account] of Object.entries(accounts)) {
         const sql = await model
            .loadQuery(`run: ${attachment}_t -> { select: * }`)
            .getSQL();
         expect(sql).toContain(
            `'az://${account}.blob.core.windows.net/shared/data/x.parquet'`,
         );
      }
   });

   it("compiles a table to a quoted az:// path, and keeps the token out of the SQL, the model and the answer", async () => {
      const runtime = new Runtime({
         connection: az,
         urlReader: {
            readURL: async () =>
               [
                  "source: s is az.table('sales.q1.parquet')",
                  "source: o is az.table('ops.day.csv')",
               ].join("\n"),
         },
      });
      const model = runtime.loadModel(new URL(testFileURL("pkg", "m.malloy")));
      const modelDef = (await model.getModel())._modelDef;
      const query = model.loadQuery(
         "run: s -> { aggregate: t is amount.sum() }",
      );
      const sql = await query.getSQL();
      const answer = await query.run();

      expect(sql).toContain(`'az://${ACCT1}/c1/sales/q1.parquet'`);
      expect(JSON.stringify(modelDef)).toContain(
         `'az://${ACCT1}/c2/ops/2026/day.csv'`,
      );
      for (const text of [
         sql,
         JSON.stringify(modelDef),
         JSON.stringify(answer.data.toObject()),
         ...ran,
      ]) {
         expect(text).not.toContain("sig=");
         for (const token of TOKENS) expect(text).not.toContain(token);
      }
   });

   it("drops a removed attachment's secret on an edit: the edit opens the file on a fresh instance holding only what it declares", async () => {
      // A networked instance is locked, so an edit to its attachments is not
      // applied in place: the old generation drains and closes, and the edit
      // opens the file again with only what it declares.
      const before = duckDBInstanceOf(az);
      await env.releaseConnections();
      const edited = buildEnvironmentMalloyConfig(
         [azConnection("az", [ATTACHED[0], ATTACHED[3]])],
         root,
         false,
         { environmentName: "envA" },
      );
      try {
         const next = (await edited.malloyConfig.connections.lookupConnection(
            "az",
         )) as DuckDBConnection;
         await next.runSQL("SELECT 1");
         expect(duckDBInstanceOf(next)).not.toBe(before);
         const names = (await secrets(next)).map((s) => s.name);
         expect(names).toHaveLength(2);
         expect(names.some((n) => SECRET("sales").test(n))).toBe(true);
         expect(names.some((n) => SECRET("west").test(n))).toBe(true);
      } finally {
         await edited.releaseConnections().catch(() => {});
      }
   });

   it("keeps another connection's same-named attachment on its own instance, under its own secret", async () => {
      const both = buildEnvironmentMalloyConfig(
         [azConnection("az2", [ATTACHED[0]])],
         root,
         false,
         { environmentName: "envA" },
      );
      try {
         const az2 = (await both.malloyConfig.connections.lookupConnection(
            "az2",
         )) as DuckDBConnection;
         await az2.runSQL("SELECT 1");
         expect(duckDBInstanceOf(az2)).not.toBe(duckDBInstanceOf(az));
         const theirs = (await secrets(az2)).map((s) => s.name);
         expect(theirs).toHaveLength(1);
         expect(theirs[0]).toMatch(SECRET("sales", "az2"));
         const ours = (await secrets()).map((s) => s.name);
         expect(ours.some((n) => SECRET("sales", "az2").test(n))).toBe(false);
      } finally {
         await both.releaseConnections().catch(() => {});
      }
   });

   it("gives no short-spelling scope to two service principals that spell one directory alike, so the short spelling fails rather than reading the wrong account", async () => {
      const dup = (await env.malloyConfig.connections.lookupConnection(
         "azdup",
      )) as DuckDBConnection;
      await dup.runSQL("SELECT 1");
      const held = await secrets(dup);
      for (const [attachment, account] of [
         ["d7", "acct7"],
         ["d8", "acct8"],
      ]) {
         const own = held.find((s) => SECRET(attachment, "azdup").test(s.name));
         const path = `az://${account}.blob.core.windows.net/shared/data/`;
         expect(own?.scope).toEqual([path]);
         expect(await secretFor(dup, `${path}x.parquet`)).toBe(own!.name);
      }
      expect(
         await secretFor(dup, "az://shared/data/x.parquet"),
      ).toBeUndefined();
   });

   it("refuses a read whose path climbs out of its attachment's directory, before it reaches Azure", async () => {
      const climbing = [
         `az://${ACCT1}/c1/sales/../other/x.parquet`,
         `az://${ACCT1}/c1/sales/%2e%2e/other/x.parquet`,
      ];
      for (const path of climbing) {
         const model = new Runtime({
            connection: az,
            urlReader: {
               readURL: async () =>
                  `source: t is az.sql("SELECT * FROM '${path}'")`,
            },
         }).loadModel(new URL(testFileURL("pkg", "climb.malloy")));
         await expect(model.getModel()).rejects.toThrow("'..'");
      }
      // A blob name that climbs is read as no attachment's table.
      const named = new Runtime({
         connection: az,
         urlReader: {
            readURL: async () =>
               "source: t is az.table('sales.../other/x.parquet')",
         },
      }).loadModel(new URL(testFileURL("pkg", "named.malloy")));
      await expect(named.getModel()).rejects.toThrow();
      expect(ran.some((sql) => sql.includes("other"))).toBe(false);
   });
});
