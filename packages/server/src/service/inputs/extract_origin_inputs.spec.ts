// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Every table an extract's query reads is an input of the version, with every
// column the query needs (docs/inputs.md, §2: "the columns builds read from
// their origin"). The load compiles an extract's readers against its target,
// not its origin, so nothing else in the version need read the origin: a
// column missing here is one whose type can change with nothing said.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { BaseConnection } from "@malloydata/malloy/connection";
import { afterAll, afterEach, beforeAll, expect, it, spyOn } from "bun:test";
import { mkdirSync } from "fs";
import { join } from "path";
import type { components } from "../../api";
import {
   usePackageLoadPool,
   writeTempPackage,
} from "../../test_helpers/temp_package";
import { buildEnvironmentMalloyConfig } from "../connections/connection";
import { DUCKLAKE } from "../connections/types/ducklake";
import { recordManagedScope } from "../connections/types/ducklake_catalog";
import * as lockdown from "../duckdb/duckdb_lockdown";
import { snapshotsChangingTables } from "../materialization";
import { unrecordedAudit } from "../governance/access_record";
import { BuildPlanRefreshingError, SourceRefusedError } from "../../errors";
import { Package } from "../package/package";
import { decodeContractInputs, type VersionContract } from "./contract";

usePackageLoadPool();

const DATA = {
   "data/orders.csv":
      "id,account_id,amount,tax,status,placed,unread\n1,7,2.5,0.5,open,2026-01-01,z\n",
   "data/accounts.csv":
      "account_id,region,tier,active,unread\n7,west,gold,true,z\n",
};
const ORDERS = `source: accounts is duckdb.table('data/accounts.csv') extend {
   primary_key: account_id
   where: active
}
source: raw_orders is duckdb.table('data/orders.csv') extend {
   join_one: accounts with account_id
   dimension: gross is amount + tax
}
`;

/** The columns each form of the query below needs. */
const NEEDED = {
   // Output, a computed output's operands, the join key, and a filter's
   // column that is in no output.
   "data/orders.csv": ["account_id", "amount", "id", "status", "tax"],
   // Output through the join, its key, its own filter, and a filter's column.
   "data/accounts.csv": ["account_id", "active", "region", "tier"],
};
const QUERY = `-> {
      where: status = 'open', accounts.tier = 'gold'
      select: id, gross, region is accounts.region
   }`;

/** One package for each way to declare the same extract. */
const FORMS: Record<
   string,
   { text: string; index?: string; needed: Record<string, string[]> }
> = {
   "a named query": {
      text: `${ORDERS}
#(extract) into="lake.orders_x"
query: orders_extract is raw_orders ${QUERY}
`,
      needed: NEEDED,
   },
   "a named query its target's source reads": {
      text: `${ORDERS}
#(extract) into="lake.orders_x"
query: orders_extract is raw_orders ${QUERY}
source: orders_x is orders_extract extend { measure: n is count() }
`,
      needed: NEEDED,
   },
   "a source written as a query": {
      text: `${ORDERS}
#(extract) into="lake.orders_x"
source: orders_x is raw_orders ${QUERY} extend { measure: n is count() }
`,
      needed: NEEDED,
   },
   "a source written as a query over a table in place": {
      text: `#(extract) into="lake.orders_x"
source: orders_x is duckdb.table('data/orders.csv') -> {
   where: status = 'open'
   select: id, gross is amount + tax
}
`,
      needed: { "data/orders.csv": ["amount", "id", "status", "tax"] },
   },
   "a source written as a query, over sources the package does not export": {
      text: `${ORDERS}
#(extract) into="lake.orders_x"
source: orders_x is raw_orders ${QUERY} extend { measure: n is count() }
`,
      index: 'import "m.malloy"\nexport { orders_x }\n',
      needed: NEEDED,
   },
   "a view": {
      text: `source: raw_orders is duckdb.table('data/orders.csv') extend {
   #(extract) into="lake.orders_x"
   view: open_orders is {
      where: status = 'open'
      select: id, gross is amount + tax
   }
}
`,
      needed: { "data/orders.csv": ["amount", "id", "status", "tax"] },
   },
   "a second stage": {
      text: `#(extract) into="lake.orders_x"
source: orders_x is duckdb.table('data/orders.csv') -> {
   where: status = 'open'
   group_by: account_id
   aggregate: gross is sum(amount + tax)
} -> { select: gross }
`,
      needed: {
         "data/orders.csv": ["account_id", "amount", "status", "tax"],
      },
   },
   "every column of the table": {
      text: `#(extract) into="lake.orders_x"
source: orders_x is duckdb.table('data/orders.csv') -> { select: * }
`,
      needed: {
         "data/orders.csv": [
            "account_id",
            "amount",
            "id",
            "placed",
            "status",
            "tax",
            "unread",
         ],
      },
   },
};

/** An extract over a table no source of the package reads. */
const IN_PLACE =
   FORMS["a source written as a query over a table in place"].text;

const lakeConnection = {
   name: "lake",
   type: "ducklake",
   managed: true,
   ducklakeConnection: {
      catalog: {
         postgresConnection: { host: "h", databaseName: "d", userName: "u" },
      },
      storage: { bucketUrl: "unused/" },
   },
} as components["schemas"]["Connection"];

const catalog = writeTempPackage({ "unused.malloy": "" }, { name: "catalog" });
const catalogFile = join(catalog.dir, "catalog.ducklake");
const data = join(catalog.dir, "lake-data");
(
   lakeConnection.ducklakeConnection!.storage as { bucketUrl: string }
).bucketUrl = `${data}/`;
const destinationConnection = {
   ...lakeConnection,
   ducklakeConnection: {
      ...lakeConnection.ducklakeConnection,
      destinationSchema: "extracts",
   },
} as components["schemas"]["Connection"];

const cleanups: (() => unknown)[] = [];
let attachSpy: { mockRestore(): void };

async function attach(
   session: DuckDBConnection,
   alias: string,
   mode: { readOnly: boolean } = { readOnly: false },
) {
   await session.runSQL("INSTALL ducklake");
   await session.runSQL("LOAD ducklake");
   const readOnly = mode.readOnly ? ", READ_ONLY" : "";
   await session.runSQL(
      `ATTACH 'ducklake:${catalogFile}' AS "${alias}" (DATA_PATH '${data}/'${readOnly})`,
   );
   lockdown.allowForLockdown(session, data);
   recordManagedScope(session, alias, [`${data}/main/`]);
   return true;
}

/** `text` loaded as a version. */
async function load(
   text: string,
   {
      index,
      data,
      inputs,
   }: {
      index?: string;
      data?: Record<string, string>;
      inputs?: NonNullable<Parameters<typeof Package.create>[5]>["inputs"];
   } = {},
): Promise<Package> {
   const temp = writeTempPackage(
      {
         ...DATA,
         ...data,
         "m.malloy": text,
         ...(index !== undefined ? { "index.malloy": index } : {}),
      },
      { name: "shop" },
   );
   cleanups.push(() => temp.cleanup());
   const destinations = [destinationConnection];
   const env = buildEnvironmentMalloyConfig([lakeConnection], temp.dir, false, {
      destinations,
   });
   cleanups.unshift(() => env.releaseConnections());
   const destinationEnv = buildEnvironmentMalloyConfig(
      destinations,
      join(temp.dir, "destinations"),
      false,
      { origin: "storage-destination", environmentName: "env" },
   );
   cleanups.unshift(() => destinationEnv.releaseConnections());
   const pkg = await Package.create(
      "env",
      "shop",
      temp.dir,
      env.malloyConfig,
      false,
      {
         versionId: "1.0.0",
         ...(inputs ? { inputs } : {}),
         extracts: {
            environmentName: "env",
            destinations: () => destinations,
            connections: () => [lakeConnection],
            destinationConfig: () => destinationEnv.malloyConfig,
            snapshotsChangingTables,
         },
      },
   );
   cleanups.unshift(() => pkg.releaseConnections());
   return pkg;
}

/** The contract the first load of `text` as a version captures. */
async function contractOf(
   text: string,
   index?: string,
): Promise<VersionContract> {
   const pkg = await load(text, index === undefined ? {} : { index });
   const contract = pkg.getInputContract();
   expect(contract).toBeDefined();
   return contract!;
}

/** The extracts `pkg` warns are not checked. */
const uncheckedExtracts = (pkg: Package) =>
   (pkg.getPackageMetadata().warnings ?? [])
      .filter((w) => w.code === "load-extract-unchecked")
      .map((w) => w.subject);

/** What refuses each extract's build, by code. */
const buildRefusals = (pkg: Package) =>
   pkg
      .getExtractPlan()
      .map((planned) => pkg.extractBuildRefusal(planned)?.finding.code);

/** `contract` without the origin tables an extract reads. */
const withoutOrigin = (contract: VersionContract): VersionContract => ({
   ...contract,
   inputs: contract.inputs.filter((i) => i.connectionName !== "duckdb"),
});

/** The columns the contract holds of each origin table. */
const originColumns = (contract: VersionContract) =>
   Object.fromEntries(
      contract.inputs
         .filter((i) => i.connectionName === "duckdb")
         // Malloy quotes a file's path in the table path it compiles.
         .map((i) => [
            i.handle.replace(/^'(.*)'$/, "$1"),
            i.columns.map((c) => c.name).sort(),
         ]),
   );

beforeAll(async () => {
   mkdirSync(data, { recursive: true });
   attachSpy = spyOn(DUCKLAKE.destination!, "attach").mockImplementation(
      (session, alias, _connection, mode) =>
         attach(session as DuckDBConnection, alias, mode),
   );
   const seed = new DuckDBConnection("seed", join(catalog.dir, "seed.duckdb"));
   try {
      await attach(seed, "lake");
      await seed.runSQL("CREATE SCHEMA IF NOT EXISTS lake.extracts");
      await seed.runSQL("DETACH lake");
   } finally {
      await seed.close();
   }
});

afterEach(async () => {
   for (const cleanup of cleanups.splice(0)) await cleanup();
});

afterAll(() => {
   attachSpy.mockRestore();
   catalog.cleanup();
});

for (const [form, { text, index, needed }] of Object.entries(FORMS)) {
   it(`holds what an extract declared as ${form} reads of its origin`, async () => {
      const pkg = await load(text, index === undefined ? {} : { index });
      // Nothing it reads is missing, so its build runs.
      expect(uncheckedExtracts(pkg)).toEqual([]);
      expect(buildRefusals(pkg)).toEqual([undefined]);
      const held = originColumns(pkg.getInputContract()!);
      for (const [table, columns] of Object.entries(needed)) {
         // More may be held (a source read whole), never less.
         expect({ table, columns: held[table] }).toEqual({
            table,
            columns: expect.arrayContaining(columns),
         });
      }
   });
}

it("holds the whole output of an `.sql()` origin", async () => {
   const contract = await contractOf(`#(extract) into="lake.orders_x"
source: orders_x is duckdb.sql("""SELECT id, amount, status FROM 'data/orders.csv'""") -> {
   where: status = 'open'
   select: id
}
`);
   const sql = contract.inputs.find((i) => i.kind === "sql");
   expect(sql?.columns.map((c) => c.name)).toEqual(["id", "amount", "status"]);
});

it("finds an extract another extract reads, at the publish and on a later load", async () => {
   const chained = `${IN_PLACE}
#(extract) into="lake.gross_x"
source: gross_x is orders_x -> { select: gross }
`;
   const published = await load(chained);
   expect(uncheckedExtracts(published)).toEqual([]);
   expect(buildRefusals(published)).toEqual([undefined, undefined]);
   const contract = published.getInputContract()!;
   const later = await load(chained, { inputs: { contract } });
   expect(uncheckedExtracts(later)).toEqual([]);
   expect(buildRefusals(later)).toEqual([undefined, undefined]);
});

it("refuses a table only an extract's query reads, once a column it filters on changes type", async () => {
   const contract = await contractOf(IN_PLACE);
   const pkg = await load(IN_PLACE, {
      inputs: { contract },
      data: {
         "data/orders.csv":
            "id,account_id,amount,tax,status,placed,unread\n1,7,2.5,0.5,3,2026-01-01,z\n",
      },
   });
   expect(
      pkg.getInputFindings().map((f) => ({
         code: f.code,
         source: f.location?.sourceName,
         names: JSON.stringify(f).includes("status"),
      })),
   ).toEqual([
      {
         code: "load-type-field-mismatch",
         source: "orders_x",
         names: true,
      },
   ]);
});

it("warns of an extract whose tables a contract captured before 0.30.1 lacks, and builds it", async () => {
   const contract = await contractOf(IN_PLACE);
   const { holdsExtractInputs, ...older } = withoutOrigin(contract);
   expect(holdsExtractInputs).toBe(true);
   expect(older.inputs.length).toBeLessThan(contract.inputs.length);
   const fromContract: boolean[] = [];
   const pkg = await load(IN_PLACE, {
      inputs: { contract: older, onCompiled: (is) => fromContract.push(is) },
   });
   expect(fromContract).toEqual([true]);
   expect(pkg.getInputContract()).toEqual(older);
   expect(pkg.getInputFindings()).toEqual([]);
   expect(uncheckedExtracts(pkg)).toEqual(["orders_x"]);
   expect(buildRefusals(pkg)).toEqual([undefined]);
});

it("refuses the build of an extract whose tables this release's contract lacks", async () => {
   const contract = withoutOrigin(await contractOf(IN_PLACE));
   const pkg = await load(IN_PLACE, { inputs: { contract } });
   expect(uncheckedExtracts(pkg)).toEqual(["orders_x"]);
   expect(buildRefusals(pkg)).toEqual(["load-extract-unchecked"]);
});

it("refuses the build of an extract whose inputs could not be read", async () => {
   const pkg = await load(IN_PLACE);
   const { inputs, ...planned } = pkg.getExtractPlan()[0];
   expect(inputs).toHaveLength(1);
   expect(pkg.extractBuildRefusal(planned)?.finding.code).toBe(
      "load-extract-unchecked",
   );
});

it("warns at a publish that could not read an extract's table, and refuses its build once the table answers", async () => {
   const fetch = BaseConnection.prototype.fetchSchemaForTables;
   let reads = 0;
   const unreachable = spyOn(
      // The prototype that defines it, so that the restore leaves no copy.
      BaseConnection.prototype,
      "fetchSchemaForTables",
   ).mockImplementation(async function (
      this: BaseConnection,
      ...[tables, options]: Parameters<typeof fetch>
   ) {
      const answer = await fetch.call(this, tables, options);
      // The binder reads it first; the load that captures the contract cannot.
      if (Object.values(tables).some((t) => t.startsWith("'data/orders")))
         reads++;
      if (reads <= 1) return answer;
      for (const [key, table] of Object.entries(tables)) {
         if (!table.startsWith("'data/orders")) continue;
         delete answer.schemas[key];
         answer.errors[key] = "no answer";
      }
      return answer;
   });
   let contract: VersionContract;
   try {
      const published = await load(IN_PLACE);
      expect(uncheckedExtracts(published)).toEqual(["orders_x"]);
      contract = published.getInputContract()!;
   } finally {
      unreachable.mockRestore();
   }
   const pkg = await load(IN_PLACE, { inputs: { contract } });
   expect(uncheckedExtracts(pkg)).toEqual(["orders_x"]);
   expect(buildRefusals(pkg)).toEqual(["load-extract-unchecked"]);
});

/** Runs `fn` while column `unread` of the orders file reads as a type no contract stores. */
async function withOddColumn<T>(fn: () => Promise<T>): Promise<T> {
   const fetch = BaseConnection.prototype.fetchSchemaForTables;
   const odd = spyOn(
      // The prototype that defines it, so that the restore leaves no copy.
      BaseConnection.prototype,
      "fetchSchemaForTables",
   ).mockImplementation(async function (
      this: BaseConnection,
      ...[tables, options]: Parameters<typeof fetch>
   ) {
      const answer = await fetch.call(this, tables, options);
      for (const [key, table] of Object.entries(tables)) {
         const schema = answer.schemas[key];
         if (!schema || !table.startsWith("'data/orders")) continue;
         answer.schemas[key] = {
            ...schema,
            fields: schema.fields.map((f) =>
               f.name === "unread"
                  ? { name: "unread", type: "sql native", rawType: "odd;type" }
                  : f,
            ),
         };
      }
      return answer;
   });
   try {
      return await fn();
   } finally {
      odd.mockRestore();
   }
}

const messages = (pkg: Package) =>
   (pkg.getPackageMetadata().warnings ?? [])
      .filter((w) => w.code === "load-extract-unchecked")
      .map((w) => w.message);

it("builds an extract over a table whose schema a contract cannot store, and names the table", async () => {
   await withOddColumn(async () => {
      const published = await load(IN_PLACE);
      const contract = published.getInputContract()!;
      expect(originColumns(contract)).toEqual({});
      const later = await load(IN_PLACE, { inputs: { contract } });
      for (const pkg of [published, later]) {
         expect(uncheckedExtracts(pkg)).toEqual(["orders_x"]);
         expect(messages(pkg)[0]).toContain("data/orders.csv");
         expect(messages(pkg)[0]).toContain("type an input contract cannot");
         expect(buildRefusals(pkg)).toEqual([undefined]);
      }
   });
});

it("answers the package's metadata while its extracts are still being planned", async () => {
   const contract = withoutOrigin(await contractOf(IN_PLACE));
   const pkg = await load(IN_PLACE, { inputs: { contract } });
   const { plan } = (pkg as unknown as { mz: { plan: object } }).mz;
   Object.defineProperty(plan, "extractPlan", {
      get() {
         throw new BuildPlanRefreshingError("being planned");
      },
   });
   expect(() => pkg.getExtractPlan()).toThrow(BuildPlanRefreshingError);
   expect(uncheckedExtracts(pkg)).toEqual(["orders_x"]);
});

it("still checks the other tables an extract reads beside one a contract cannot store", async () => {
   const { text } = FORMS["a named query"];
   const pkg = await withOddColumn(async () => {
      const contract = await contractOf(text);
      expect(Object.keys(originColumns(contract))).toEqual([
         "data/accounts.csv",
      ]);
      return load(text, {
         inputs: { contract },
         data: {
            "data/accounts.csv":
               "account_id,region,tier,active,unread\n7,west,3,true,z\n",
         },
      });
   });
   expect(buildRefusals(pkg)).toEqual(["load-type-field-mismatch"]);
});

it("refuses an extract beside one a contract cannot store, when its own table is missing for no such reason", async () => {
   await withOddColumn(async () => {
      const { text } = FORMS["a named query"];
      const contract = withoutOrigin(await contractOf(text));
      expect(contract.unstorable).toHaveLength(1);
      const pkg = await load(text, { inputs: { contract } });
      expect(buildRefusals(pkg)).toEqual(["load-extract-unchecked"]);
      expect(messages(pkg)[0]).toContain("Its builds are refused");
      // A list that names no inputs excuses none.
      expect(
         decodeContractInputs({ ...contract, unstorable: [{}] }).contract
            .unstorable,
      ).toBeUndefined();
   });
});

// Text that no longer compiles over the table as it is now.
for (const [change, csv] of [
   ["gone", "id,account_id,tax,status\n1,7,0.5,open\n"],
   ["text", "id,account_id,amount,tax,status\n1,7,x,0.5,open\n"],
] as const) {
   it(`plans an extract whose operand is ${change}, and refuses its build`, async () => {
      const contract = await contractOf(IN_PLACE);
      const pkg = await load(IN_PLACE, {
         inputs: { contract },
         data: { "data/orders.csv": csv },
      });
      expect(pkg.getExtractPlan().map((p) => p.refusal)).toEqual([undefined]);
      expect(buildRefusals(pkg)).toEqual([
         change === "gone"
            ? "load-type-field-missing"
            : "load-type-field-mismatch",
      ]);
   });
}

// A live source over the extract's table, which never reads `status`.
const WITH_LIVE = `${IN_PLACE}
source: live is duckdb.table('data/orders.csv') extend { except: status }
`;
const RETYPED = {
   "data/orders.csv":
      "id,account_id,amount,tax,status,placed,unread\n1,7,2.5,0.5,3,2026-01-01,z\n",
};
const LIVE_QUERY = "run: live -> { select: id }";

/** `text` published, then loaded over `data`. */
async function drifted(text: string, data: Record<string, string>) {
   return load(text, { inputs: { contract: await contractOf(text) }, data });
}

async function answers(pkg: Package, query: string) {
   await pkg.getModel("m.malloy")!.runQuery(unrecordedAudit(), {
      query,
      filterParams: {},
      responseShape: "compact",
   });
   return true;
}

it("answers a live source that does not read the column only the extract reads", async () => {
   const pkg = await drifted(WITH_LIVE, RETYPED);
   expect(await answers(pkg, LIVE_QUERY)).toBe(true);
   expect(pkg.refusedSources()).toEqual([]);
   expect(buildRefusals(pkg)).toEqual(["load-type-field-mismatch"]);
});

it("refuses a live source while a model file does not compile, since what that one reads is not known", async () => {
   const pkg = await load(WITH_LIVE, {
      inputs: {
         contract: await contractOf(WITH_LIVE),
         refuseFailedModels: true,
      },
      data: { ...RETYPED, "broken.malloy": "source: broken is nowhere\n" },
   });
   await expect(answers(pkg, LIVE_QUERY)).rejects.toBeInstanceOf(
      SourceRefusedError,
   );
});

for (const [why, text, data] of [
   [
      "that reads the changed column in a filter alone",
      WITH_LIVE.replace(
         "extend { except: status }",
         "extend { where: status = 'open' } extend { except: status }",
      ),
      RETYPED,
   ],
   [
      "that shows the changed column",
      WITH_LIVE.replace(" extend { except: status }", ""),
      RETYPED,
   ],
   [
      "one of whose own columns changed too",
      WITH_LIVE,
      {
         "data/orders.csv": RETYPED["data/orders.csv"].replace("1,7", "a,7"),
      },
   ],
] as const) {
   it(`refuses a live source ${why}`, async () => {
      const pkg = await drifted(text, data);
      await expect(answers(pkg, LIVE_QUERY)).rejects.toBeInstanceOf(
         SourceRefusedError,
      );
   });
}
